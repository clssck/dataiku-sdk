import { describe, expect, it } from "bun:test";
import { lstat, mkdtemp, readFile, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { DataikuClient } from "../src/client.js";
import { ClientValidationError, DataikuError } from "../src/errors.js";
import {
	applyGroupingPayload,
	buildRecipeCreateRequest,
	groupingPayloadConfig,
	prepareSteps,
	recipeCreateWarnings,
} from "../src/resources/recipe-create.js";
import type { RecipeCreateOptions, RecipeUpdateSchemaResult } from "../src/schemas.js";

async function readBody(req: IncomingMessage): Promise<string> {
	let body = "";
	for await (const chunk of req) {
		body += chunk.toString();
	}
	return body;
}

function sendJson(res: ServerResponse, body: unknown, status = 200): void {
	res.statusCode = status;
	res.setHeader("Content-Type", "application/json");
	res.end(JSON.stringify(body));
}

function createClient(url: string): DataikuClient {
	return new DataikuClient({
		url,
		apiKey: "test-key",
		projectKey: "TEST",
	});
}

async function withRecipeServer(
	handler: (req: IncomingMessage, res: ServerResponse) => Promise<void> | void,
	run: (url: string) => Promise<void>,
): Promise<void> {
	const server = createServer((req, res) => {
		void Promise.resolve(handler(req, res)).catch((error: unknown) => {
			res.statusCode = 500;
			res.end(error instanceof Error ? error.message : String(error));
		});
	});

	await new Promise<void>((resolvePromise, rejectPromise) => {
		server.listen(0, "127.0.0.1", (error?: Error) => {
			if (error) {
				rejectPromise(error);
				return;
			}
			resolvePromise();
		});
	});

	const { port } = server.address() as AddressInfo;
	const url = `http://127.0.0.1:${String(port)}`;
	try {
		await run(url);
	} finally {
		await new Promise<void>((resolvePromise, rejectPromise) => {
			server.close((error) => {
				if (error) {
					rejectPromise(error);
					return;
				}
				resolvePromise();
			});
		});
	}
}

function schemaUpdateServer(
	computables: Array<Record<string, unknown>>,
	requests: string[],
	applied: Array<Record<string, unknown>>,
	schemaUpdateStatus = 200,
) {
	return async (req: IncomingMessage, res: ServerResponse) => {
		const url = new URL(req.url ?? "/", "http://localhost");
		requests.push(`${req.method} ${url.pathname}`);
		if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
			sendJson(res, { name: "sync_output_ds" });
			return;
		}
		if (
			req.method === "GET" &&
			url.pathname === "/public/api/projects/TEST/recipes/sync_output_ds/schema-update"
		) {
			if (schemaUpdateStatus !== 200) {
				sendJson(res, { message: "Input dataset has no schema" }, schemaUpdateStatus);
				return;
			}
			sendJson(res, { totalIncompatibilities: computables.length, computables, recipeChanges: [] });
			return;
		}
		if (
			req.method === "POST" &&
			url.pathname === "/public/api/projects/TEST/recipes/sync_output_ds/actions/updateOutputSchema"
		) {
			applied.push(JSON.parse(await readBody(req)) as Record<string, unknown>);
			sendJson(res, { hasAnyProblem: false, datasetsNeedingAction: [] });
			return;
		}
		res.statusCode = 404;
		res.end("unexpected request");
	};
}

describe("RecipesResource", () => {
	it("guards empty successful responses and keeps payload query parameters", async () => {
		let requestedPath = "";

		await withRecipeServer(
			(req, res) => {
				requestedPath = req.url ?? "";
				res.statusCode = 200;
				res.end("");
			},
			async (url) => {
				const client = createClient(url);
				let error: unknown;
				try {
					await client.recipes.get("missing recipe", {
						includePayload: true,
						payloadMaxLines: 25,
					});
				} catch (caught) {
					error = caught;
				}

				expect(error).toBeInstanceOf(DataikuError);
				const dataikuError = error as DataikuError;
				expect(dataikuError.status).toBe(404);
				expect(dataikuError.category).toBe("not_found");
				expect(dataikuError.message).toContain(
					'Recipe "missing recipe" not found in project "TEST"',
				);
			},
		);

		expect(requestedPath).toBe(
			"/public/api/projects/TEST/recipes/missing%20recipe?includePayload=true&payloadMaxLines=25",
		);
	});

	it("omits payload unless includePayload is requested", async () => {
		await withRecipeServer(
			(req, res) => {
				expect(req.url).toBe("/public/api/projects/TEST/recipes/with-payload");
				sendJson(res, {
					recipe: { name: "with-payload", type: "python" },
					payload: "print('large payload')\n",
				});
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.get("with-payload");
				expect(result).toEqual({
					recipe: { name: "with-payload", type: "python" },
				});
			},
		);
	});

	it("deep-merges nested recipe fields during update", async () => {
		const currentRecipe = {
			recipe: {
				name: "nested-recipe",
				type: "python",
				params: {
					nested: {
						keep: true,
						replace: "old",
					},
					preserved: {
						value: 1,
					},
				},
				scriptSettings: {
					engine: "python",
				},
			},
			metadata: {
				version: 1,
			},
		};
		let updatedBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				if (req.method === "GET") {
					sendJson(res, currentRecipe);
					return;
				}
				if (req.method === "PUT") {
					updatedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}
				res.statusCode = 405;
				res.end("Unexpected method");
			},
			async (url) => {
				const client = createClient(url);
				await client.recipes.update("nested-recipe", {
					metadata: {
						version: 2,
					},
					recipe: {
						params: {
							nested: {
								replace: "new",
								added: "value",
							},
						},
					},
				});
			},
		);

		expect(updatedBody).toBeDefined();
		expect(updatedBody).toMatchObject({
			metadata: {
				version: 2,
			},
			recipe: {
				name: "nested-recipe",
				type: "python",
				params: {
					nested: {
						keep: true,
						replace: "new",
						added: "value",
					},
					preserved: {
						value: 1,
					},
				},
				scriptSettings: {
					engine: "python",
				},
			},
		});
	});

	it("rejects recipe definition fields at the root of update payloads", async () => {
		await withRecipeServer(
			(_req, res) => {
				sendJson(res, {
					recipe: {
						name: "nested-recipe",
						type: "python",
						outputs: {},
					},
				});
			},
			async (url) => {
				const client = createClient(url);
				await expect(
					client.recipes.update("nested-recipe", {
						outputs: {
							main: { items: [{ ref: "folder-id", appendMode: false }] },
						},
					}),
				).rejects.toThrow('must be nested under "recipe"');
			},
		);
	});

	it("rejects envSelection outside recipe.params on update without sending a PUT", async () => {
		let puts = 0;
		await withRecipeServer(
			(req, res) => {
				if (req.method === "PUT") puts += 1;
				sendJson(res, {
					recipe: {
						name: "env-recipe",
						type: "python",
						params: { envSelection: { envMode: "INHERIT" } },
					},
				});
			},
			async (url) => {
				const client = createClient(url);
				const envSelection = { envMode: "EXPLICIT_ENV", envName: "py39" };
				const atRoot = await client.recipes
					.update("env-recipe", { envSelection })
					.catch((error: unknown) => error);
				expect(atRoot).toMatchObject({
					code: "validation_failed",
					message: expect.stringContaining(
						'{"recipe":{"params":{"envSelection":{"envMode":"EXPLICIT_ENV","envName":"py311_env"}}}}',
					),
				});
				const underRecipe = await client.recipes
					.update("env-recipe", { recipe: { envSelection } })
					.catch((error: unknown) => error);
				expect(underRecipe).toMatchObject({
					code: "validation_failed",
					message: expect.stringContaining("recipe.envSelection"),
				});
			},
		);
		expect(puts).toBe(0);
	});

	it("replaces recipe.params.envSelection instead of merging so no stale envName remains", async () => {
		let updatedBody: Record<string, unknown> | undefined;
		await withRecipeServer(
			async (req, res) => {
				if (req.method === "GET") {
					sendJson(res, {
						recipe: {
							name: "env-recipe",
							type: "python",
							params: {
								envSelection: { envMode: "EXPLICIT_ENV", envName: "py39" },
								other: { keep: true },
							},
						},
					});
					return;
				}
				updatedBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
				sendJson(res, { ok: true });
			},
			async (url) => {
				const client = createClient(url);
				await client.recipes.update("env-recipe", {
					recipe: { params: { envSelection: { envMode: "INHERIT" } } },
				});
			},
		);
		expect(updatedBody?.recipe).toMatchObject({
			params: { envSelection: { envMode: "INHERIT" }, other: { keep: true } },
		});
		// toMatchObject ignores extra keys, so assert the stale envName is gone explicitly.
		expect(JSON.stringify(updatedBody)).not.toContain("envName");
	});

	it("clones recipe graph, settings, and payload with output rewrites", async () => {
		const requests: string[] = [];
		let postBody: Record<string, unknown> | undefined;
		let putBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}${url.search}`);
				if (req.method === "GET") {
					sendJson(res, {
						recipe: {
							name: "source_recipe",
							type: "python",
							inputs: { main: { items: [{ ref: "input_ds" }] } },
							outputs: { main: { items: [{ ref: "old_output", appendMode: false }] } },
							params: { envSelection: { envMode: "EXPLICIT_ENV", envName: "py39" } },
							versionTag: { versionNumber: 12 },
							neverBuilt: false,
						},
						payload:
							"# old_output should remain in comments\nvalue = 'old_output'\ndataiku.Dataset('old_output').write_with_schema(df)\ndataiku.Dataset('old_output_extra')\n",
					});
					return;
				}
				if (req.method === "POST") {
					postBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { recipeName: "target_recipe" });
					return;
				}
				if (req.method === "PUT") {
					putBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.clone("source_recipe", {
					name: "target_recipe",
					outputDataset: "new_output",
				});
				expect(result.outputRewrites).toEqual({ old_output: "new_output" });
			},
		);

		expect(requests).toEqual([
			"GET /public/api/projects/TEST/recipes/source_recipe?includePayload=true",
			"POST /public/api/projects/TEST/recipes/",
			"PUT /public/api/projects/TEST/recipes/target_recipe",
		]);
		expect(postBody).toBeDefined();
		const prototype = (postBody as Record<string, unknown>).recipePrototype as Record<
			string,
			unknown
		>;
		expect(prototype).toMatchObject({
			name: "target_recipe",
			projectKey: "TEST",
			outputs: { main: { items: [{ ref: "new_output", appendMode: false }] } },
			params: { envSelection: { envMode: "EXPLICIT_ENV", envName: "py39" } },
		});
		expect(prototype.versionTag).toBeUndefined();
		expect(prototype.neverBuilt).toBeUndefined();
		expect(
			((postBody as Record<string, unknown>).creationSettings as { script?: string }).script,
		).toContain("new_output");
		expect(putBody?.payload as string).toContain("new_output");
		expect(putBody?.payload as string).toContain("# old_output should remain in comments");
		expect(putBody?.payload as string).toContain("value = 'old_output'");
		expect(putBody?.payload as string).toContain("dataiku.Dataset('old_output_extra')");
	});

	it("applies explicit payload text rewrites globally", async () => {
		let putBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				if (req.method === "GET") {
					sendJson(res, {
						recipe: {
							name: "source_recipe",
							type: "python",
							outputs: { main: { items: [{ ref: "old_output" }] } },
						},
						payload: "# old_column is a literal note\ndataiku.Dataset('old_output')\n",
					});
					return;
				}
				if (req.method === "POST") {
					sendJson(res, { recipeName: "target_recipe" });
					return;
				}
				if (req.method === "PUT") {
					putBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				await client.recipes.clone("source_recipe", {
					name: "target_recipe",
					outputDataset: "new_output",
					payloadTextRewrites: { old_column: "new_column" },
				});
			},
		);

		expect(putBody?.payload as string).toContain("# new_column is a literal note");
		expect(putBody?.payload as string).toContain("dataiku.Dataset('new_output')");
	});

	it("rewrites cloned recipe dataset payload tokens once without touching identifier prefixes", async () => {
		let putBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				if (req.method === "GET") {
					sendJson(res, {
						recipe: {
							name: "source_recipe",
							type: "python",
							inputs: { main: { items: [{ ref: "mutb_in" }] } },
							outputs: { main: { items: [{ ref: "mutb_out" }] } },
						},
						payload: 'import dataiku\nsource = dataiku.Dataset("mutb_in")\nkept = "mutb_input"\n',
					});
					return;
				}
				if (req.method === "POST") {
					sendJson(res, { recipeName: "target_recipe" });
					return;
				}
				if (req.method === "PUT") {
					putBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				await client.recipes.clone("source_recipe", {
					name: "target_recipe",
					payloadTextRewrites: { mutb_in: "mutb_in2", mutb_in2: "mutb_in3" },
				});
			},
		);

		const payload = putBody?.payload as string;
		expect(payload).toContain('dataiku.Dataset("mutb_in2")');
		expect(payload).toContain('kept = "mutb_input"');
		expect(payload).not.toContain('dataiku.Dataset("mutb_in3")');
	});

	it("rewrites SQL FROM and JOIN table references without global text replacement", async () => {
		let putBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				if (req.method === "GET") {
					sendJson(res, {
						recipe: {
							name: "source_recipe",
							type: "sql_query",
							inputs: {
								main: { items: [{ ref: "old_input" }] },
								lookup: { items: [{ ref: "old_lookup" }] },
							},
							outputs: { main: { items: [{ ref: "old_output" }] } },
						},
						payload:
							'SELECT *\nFROM old_input oi\nJOIN "old_lookup" l ON oi.id = l.id\nJOIN old_input_extra untouched ON true\n',
					});
					return;
				}
				if (req.method === "POST") {
					sendJson(res, { recipeName: "target_recipe" });
					return;
				}
				if (req.method === "PUT") {
					putBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				await client.recipes.clone("source_recipe", {
					name: "target_recipe",
					inputRewrites: {
						old_input: "new_input",
						old_lookup: "new_lookup",
					},
				});
			},
		);

		const payload = putBody?.payload as string;
		expect(payload).toContain("FROM new_input oi");
		expect(payload).toContain('JOIN "new_lookup" l');
		expect(payload).toContain("JOIN old_input_extra untouched");
		expect(payload).not.toContain("FROM old_input oi");
	});

	it("rejects unsafe SQL rewrite targets for unquoted table references", async () => {
		await withRecipeServer(
			(req, res) => {
				if (req.method === "GET") {
					sendJson(res, {
						recipe: {
							name: "source_recipe",
							type: "sql_query",
							inputs: { main: { items: [{ ref: "old_input" }] } },
							outputs: { main: { items: [{ ref: "old_output" }] } },
						},
						payload: "SELECT *\nFROM old_input oi\n",
					});
					return;
				}
				res.statusCode = 500;
				res.end("Unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				await expect(
					client.recipes.clone("source_recipe", {
						name: "target_recipe",
						inputRewrites: { old_input: "old_input; DROP TABLE secrets; --" },
					}),
				).rejects.toThrow("Unsafe SQL rewrite target");
			},
		);
	});

	it("rejects one storage override for multiple copied output datasets", async () => {
		await withRecipeServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				expect(req.method).toBe("GET");
				expect(url.pathname).toBe("/public/api/projects/TEST/recipes/source_recipe");
				sendJson(res, {
					recipe: {
						name: "source_recipe",
						type: "python",
						outputs: {
							main: {
								items: [{ ref: "old_output_a" }, { ref: "old_output_b" }],
							},
						},
					},
					payload: "",
				});
			},
			async (url) => {
				const client = createClient(url);
				await expect(
					client.recipes.clone("source_recipe", {
						name: "target_recipe",
						outputRewrites: {
							old_output_a: "new_output_a",
							old_output_b: "new_output_b",
						},
						copyOutputSettings: true,
						outputPath: "/dataiku/TEST/reused",
					}),
				).rejects.toThrow("Cannot reuse --path or --metastore-table");
			},
		);
	});

	it("downloads recipe code with an inferred file extension", async () => {
		const sparkRPayload = "library(SparkR)\r\nprint('café')\r\n";
		const payloadByRecipeName: Record<string, { type: string; payload: string; ext: string }> = {
			"python-recipe": { type: "python", payload: "print('python')\n", ext: ".py" },
			"sql-recipe": { type: "sql_query", payload: "select 1;\n", ext: ".sql" },
			"shell-recipe": { type: "shell", payload: "echo shell\n", ext: ".sh" },
			"r-recipe": { type: "r", payload: "print('r')\n", ext: ".R" },
			"sparkr-recipe": { type: "sparkr", payload: sparkRPayload, ext: ".R" },
			"scala-recipe": { type: "spark_scala", payload: "println(1)\n", ext: ".scala" },
			"unknown-recipe": { type: "visual_prepare", payload: "payload\n", ext: ".txt" },
		};
		const requestedPaths: string[] = [];
		const tempDir = await mkdtemp(join(tmpdir(), "recipes-download-"));
		const resolvedTempDir = await realpath(tempDir);
		const originalCwd = process.cwd();

		try {
			process.chdir(tempDir);
			await withRecipeServer(
				(req, res) => {
					requestedPaths.push(req.url ?? "");
					const recipeName = decodeURIComponent((req.url ?? "").split("/").pop()!.split("?")[0]);
					const recipe = payloadByRecipeName[recipeName];
					if (!recipe) {
						res.statusCode = 404;
						res.end("Not found");
						return;
					}
					sendJson(res, {
						recipe: { type: recipe.type },
						payload: recipe.payload,
					});
				},
				async (url) => {
					const client = createClient(url);
					for (const [recipeName, expected] of Object.entries(payloadByRecipeName)) {
						const filePath = await client.recipes.downloadCode(recipeName);
						expect(await realpath(filePath)).toBe(
							resolve(resolvedTempDir, `${recipeName}${expected.ext}`),
						);
						expect(await readFile(filePath, "utf-8")).toBe(expected.payload);
					}

					const outputPath = resolve(resolvedTempDir, "custom-name.code");
					const filePath = await client.recipes.downloadCode("sparkr-recipe", { outputPath });
					expect(filePath).toBe(outputPath);
					expect(await readFile(filePath)).toEqual(Buffer.from(sparkRPayload));
				},
			);
		} finally {
			process.chdir(originalCwd);
			await rm(tempDir, { recursive: true, force: true });
		}

		expect(requestedPaths).toEqual([
			"/public/api/projects/TEST/recipes/python-recipe?includePayload=true",
			"/public/api/projects/TEST/recipes/sql-recipe?includePayload=true",
			"/public/api/projects/TEST/recipes/shell-recipe?includePayload=true",
			"/public/api/projects/TEST/recipes/r-recipe?includePayload=true",
			"/public/api/projects/TEST/recipes/sparkr-recipe?includePayload=true",
			"/public/api/projects/TEST/recipes/scala-recipe?includePayload=true",
			"/public/api/projects/TEST/recipes/unknown-recipe?includePayload=true",
			"/public/api/projects/TEST/recipes/sparkr-recipe?includePayload=true",
		]);
	});

	it("replaces recipe download symlinks without writing their targets", async () => {
		const tempDir = await mkdtemp(join(tmpdir(), "recipes-download-symlink-"));
		const resolvedTempDir = await realpath(tempDir);
		const codeTarget = join(resolvedTempDir, "code-target");
		const definitionTarget = join(resolvedTempDir, "definition-target");
		const codeOutput = join(resolvedTempDir, "linked-recipe.py");
		const definitionOutput = join(resolvedTempDir, "linked-recipe.json");
		const recipe = { name: "linked-recipe", type: "python" };
		const originalCwd = process.cwd();
		try {
			await writeFile(codeTarget, "original code target");
			await writeFile(definitionTarget, "original definition target");
			await symlink(codeTarget, codeOutput);
			await symlink(definitionTarget, definitionOutput);
			process.chdir(resolvedTempDir);

			await withRecipeServer(
				(req, res) => {
					const url = new URL(req.url ?? "/", "http://localhost");
					sendJson(
						res,
						url.searchParams.has("includePayload")
							? { recipe, payload: "print('downloaded')\n" }
							: recipe,
					);
				},
				async (url) => {
					const client = createClient(url);
					expect(await client.recipes.downloadCode("linked-recipe")).toBe(codeOutput);
					expect(await client.recipes.download("linked-recipe")).toBe(definitionOutput);
				},
			);

			expect(await readFile(codeTarget, "utf-8")).toBe("original code target");
			expect(await readFile(definitionTarget, "utf-8")).toBe("original definition target");
			expect((await lstat(codeOutput)).isFile()).toBe(true);
			expect((await lstat(definitionOutput)).isFile()).toBe(true);
			expect(await readFile(codeOutput, "utf-8")).toBe("print('downloaded')\n");
			expect(await readFile(definitionOutput, "utf-8")).toBe(JSON.stringify(recipe, null, 2));
		} finally {
			process.chdir(originalCwd);
			await rm(tempDir, { recursive: true, force: true });
		}
	});

	it("throws when downloadCode has no payload to write", async () => {
		await withRecipeServer(
			(_, res) => {
				sendJson(res, {
					recipe: { type: "python" },
				});
			},
			async (url) => {
				const client = createClient(url);
				await expect(client.recipes.downloadCode("empty")).rejects.toThrow(
					'Recipe "empty" has no code payload.',
				);
			},
		);
	});

	it("creates input-free generator recipes with an empty input role", async () => {
		let recipeCreateBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [{ name: "generated", type: "Filesystem", managed: true }]);
					return;
				}
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					recipeCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { name: "generate_data" });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.create({
					type: "python",
					name: "generate_data",
					outputDataset: "generated",
					outputConnection: "filesystem_managed",
				});

				expect(result.recipeName).toBe("generate_data");
			},
		);

		expect(recipeCreateBody).toMatchObject({
			recipePrototype: {
				type: "python",
				name: "generate_data",
				inputs: { main: { items: [] } },
				outputs: { main: { items: [{ ref: "generated", appendMode: false }] } },
			},
		});
	});

	it("provisions missing outputs through the managed-dataset endpoint on the explicit connection", async () => {
		const requests: string[] = [];
		let datasetCreateBody: Record<string, unknown> | undefined;
		let recipeCreateBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}`);

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [
						{
							name: "input_ds",
							type: "Filesystem",
							params: { connection: "s3_conn" },
							managed: true,
						},
					]);
					return;
				}

				if (
					req.method === "POST" &&
					url.pathname === "/public/api/projects/TEST/datasets/managed"
				) {
					datasetCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					res.statusCode = 204;
					res.end();
					return;
				}

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					recipeCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { name: "python_output_ds" });
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.create({
					type: "python",
					inputDatasets: ["input_ds"],
					outputDataset: "output_ds",
					outputConnection: "s3_conn",
				});

				expect(result).toEqual({
					recipeName: "python_output_ds",
					type: "python",
					createdDatasets: ["output_ds"],
					joinConfigured: false,
					outputProvisioningFallbackUsed: false,
				});
			},
		);

		expect(requests).toEqual([
			"GET /public/api/projects/TEST/datasets/",
			"POST /public/api/projects/TEST/datasets/managed",
			"POST /public/api/projects/TEST/recipes/",
		]);
		// DSS derives type, path, and format from the connection; the client sends no guessed params.
		expect(datasetCreateBody).toEqual({
			name: "output_ds",
			creationSettings: { connectionId: "s3_conn" },
		});
		expect(recipeCreateBody).toMatchObject({
			recipePrototype: {
				type: "python",
				name: "python_output_ds",
			},
		});
	});

	describe("failed create rolls back provisioned outputs", () => {
		const datasetsPath = "/public/api/projects/TEST/datasets/";
		const createOpts: RecipeCreateOptions = {
			type: "python",
			inputDatasets: ["input_ds"],
			outputDataset: "output_ds",
			outputConnection: "s3_conn",
		};

		function rollbackHandler(state: {
			requests: string[];
			existing: string[];
			recipeBody: string;
			failDelete?: boolean;
			/** Recipe that DSS committed despite the error, writing `output_ds`. */
			committedRecipe?: string;
			failGraph?: boolean;
			rawGraph?: Record<string, unknown>;
		}) {
			return async (req: IncomingMessage, res: ServerResponse) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				state.requests.push(`${req.method} ${url.pathname}`);
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/flow/graph/") {
					if (state.failGraph) {
						res.statusCode = 403;
						res.end(JSON.stringify({ message: "graph forbidden" }));
						return;
					}
					if (state.rawGraph) {
						sendJson(res, state.rawGraph);
						return;
					}
					const nodes: Record<string, unknown> = {
						input_ds: { type: "COMPUTABLE_DATASET", name: "input_ds" },
						output_ds: { type: "COMPUTABLE_DATASET", name: "output_ds" },
					};
					if (state.committedRecipe) {
						nodes[state.committedRecipe] = {
							type: "RECIPE",
							name: state.committedRecipe,
							predecessors: ["input_ds"],
							successors: ["output_ds"],
						};
					}
					sendJson(res, { nodes });
					return;
				}
				if (req.method === "GET" && url.pathname === datasetsPath) {
					sendJson(
						res,
						state.existing.map((name) => ({
							name,
							managed: true,
							params: { connection: "s3_conn" },
						})),
					);
					return;
				}
				if (req.method === "POST" && url.pathname === `${datasetsPath}managed`) {
					await readBody(req);
					res.statusCode = 204;
					res.end();
					return;
				}
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					await readBody(req);
					res.statusCode = 500;
					res.setHeader("content-type", "application/json");
					res.end(JSON.stringify({ message: state.recipeBody }));
					return;
				}
				if (req.method === "DELETE" && url.pathname.startsWith(datasetsPath)) {
					if (state.failDelete) {
						res.statusCode = 403;
						res.end(JSON.stringify({ message: "delete forbidden" }));
						return;
					}
					res.statusCode = 204;
					res.end();
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			};
		}

		it("deletes the dataset it created and rethrows the original error with the rollback outcome", async () => {
			const state = {
				requests: [] as string[],
				existing: ["input_ds"],
				recipeBody: "Recipe exploded",
			};
			let caught: unknown;
			await withRecipeServer(rollbackHandler(state), async (url) => {
				caught = await createClient(url)
					.recipes.create(createOpts)
					.catch((error: unknown) => error);
			});

			expect(caught).toBeInstanceOf(DataikuError);
			const error = caught as DataikuError;
			expect(error.status).toBe(500);
			expect(error.message).toContain("Recipe exploded");
			expect(state.requests).toContain("DELETE /public/api/projects/TEST/datasets/output_ds");
			expect(state.requests.filter((r) => r.startsWith("DELETE")).length).toBe(1);
			expect(error.details?.["createdDatasetsDeleted"]).toEqual(["output_ds"]);
			expect(error.details?.["createdDatasetsNotDeleted"]).toEqual([]);
		});

		it("rolls back after the output-provisioning retry also fails", async () => {
			const state = {
				requests: [] as string[],
				existing: ["input_ds"],
				recipeBody: "Root path of the dataset input_ds does not exist",
			};
			let caught: unknown;
			await withRecipeServer(rollbackHandler(state), async (url) => {
				caught = await createClient(url)
					.recipes.create(createOpts)
					.catch((error: unknown) => error);
			});

			expect(caught).toBeInstanceOf(DataikuError);
			expect(
				state.requests.filter((r) => r === "DELETE /public/api/projects/TEST/datasets/output_ds")
					.length,
			).toBe(1);
			expect((caught as DataikuError).details?.["createdDatasetsDeleted"]).toEqual(["output_ds"]);
		});

		it("reports datasets whose rollback deletion failed", async () => {
			const state = {
				requests: [] as string[],
				existing: ["input_ds"],
				recipeBody: "Recipe exploded",
				failDelete: true,
			};
			let caught: unknown;
			await withRecipeServer(rollbackHandler(state), async (url) => {
				caught = await createClient(url)
					.recipes.create(createOpts)
					.catch((error: unknown) => error);
			});

			const error = caught as DataikuError;
			expect(error.status).toBe(500);
			expect(error.details?.["createdDatasetsDeleted"]).toEqual([]);
			const notDeleted = error.details?.["createdDatasetsNotDeleted"] as Array<{
				name: string;
				error: string;
			}>;
			expect(notDeleted.map((entry) => entry.name)).toEqual(["output_ds"]);
			expect(notDeleted[0]?.error).toContain("delete forbidden");
		});

		it("never deletes a pre-existing output dataset", async () => {
			const state = {
				requests: [] as string[],
				existing: ["input_ds", "output_ds"],
				recipeBody: "Recipe exploded",
			};
			let caught: unknown;
			await withRecipeServer(rollbackHandler(state), async (url) => {
				caught = await createClient(url)
					.recipes.create(createOpts)
					.catch((error: unknown) => error);
			});

			expect(caught).toBeInstanceOf(DataikuError);
			expect(state.requests.some((r) => r.startsWith("DELETE"))).toBe(false);
			expect((caught as DataikuError).details).toBeUndefined();
		});

		it("keeps a created output that a recipe already writes, since DSS may have committed it", async () => {
			const state = {
				requests: [] as string[],
				existing: ["input_ds"],
				recipeBody: "Recipe exploded",
				committedRecipe: "python_renamed",
			};
			let caught: unknown;
			await withRecipeServer(rollbackHandler(state), async (url) => {
				caught = await createClient(url)
					.recipes.create(createOpts)
					.catch((error: unknown) => error);
			});

			if (!(caught instanceof DataikuError)) throw caught;
			expect(state.requests.some((r) => r.startsWith("DELETE"))).toBe(false);
			expect(caught.details?.["createdDatasetsDeleted"]).toEqual([]);
			expect(caught.details?.["createdDatasetsKept"]).toEqual([
				{ name: "output_ds", reason: "written by recipe python_renamed" },
			]);
		});

		it("keeps a managed output when DSS reports its same-named producer in the same graph node", async () => {
			const state = {
				requests: [] as string[],
				existing: ["input_ds"],
				recipeBody: "Recipe exploded",
				rawGraph: {
					datasets: ["input_ds", "output_ds"],
					recipes: ["output_ds"],
					nodes: {
						input_ds: { type: "COMPUTABLE_DATASET", ref: "input_ds", successors: ["output_ds"] },
						output_ds: {
							type: "COMPUTABLE_DATASET",
							ref: "output_ds",
							predecessors: ["output_ds"],
						},
					},
				},
			};
			await withRecipeServer(rollbackHandler(state), async (url) => {
				const error = await createClient(url)
					.recipes.create(createOpts)
					.catch((cause: unknown) => cause);
				if (!(error instanceof DataikuError)) throw error;
				expect(error.status).toBe(500);
				expect(error.message).toContain(state.recipeBody);
				expect(error.details?.["createdDatasetsDeleted"]).toEqual([]);
				expect(error.details?.["createdDatasetsNotDeleted"]).toEqual([]);
				expect(error.details?.["createdDatasetsKept"]).toEqual([
					{ name: "output_ds", reason: "written by recipe output_ds" },
				]);
			});
			expect(state.requests).toContain(`POST ${datasetsPath}managed`);
			expect(state.requests.some((request) => request.startsWith("DELETE "))).toBe(false);
		});

		it("keeps created outputs when the flow graph cannot be read", async () => {
			const state = {
				requests: [] as string[],
				existing: ["input_ds"],
				recipeBody: "Recipe exploded",
				failGraph: true,
			};
			let caught: unknown;
			await withRecipeServer(rollbackHandler(state), async (url) => {
				caught = await createClient(url)
					.recipes.create(createOpts)
					.catch((error: unknown) => error);
			});

			if (!(caught instanceof DataikuError)) throw caught;
			expect(caught.status).toBe(500);
			expect(state.requests.some((r) => r.startsWith("DELETE"))).toBe(false);
			const kept = caught.details?.["createdDatasetsKept"];
			expect(Array.isArray(kept) && kept.length === 1 && kept[0].name === "output_ds").toBe(true);
			expect(JSON.stringify(kept)).toContain("graph forbidden");
		});
	});

	const computedColumns = [
		{ name: "id", type: "bigint" },
		{ name: "category", type: "string" },
	];

	it("writes the DSS-computed schema to a visual-recipe output whose schema is empty", async () => {
		const requests: string[] = [];
		const applied: Array<Record<string, unknown>> = [];
		await withRecipeServer(
			schemaUpdateServer(
				[
					{
						type: "DATASET",
						datasetName: "output_ds",
						previousSchemaWasEmpty: true,
						incompatibilities: ["The existing schema is empty"],
						newSchema: { columns: computedColumns, userModified: true },
					},
				],
				requests,
				applied,
			),
			async (url) => {
				const result = await createClient(url).recipes.create({
					type: "sync",
					inputDatasets: ["input_ds"],
					outputDataset: "output_ds",
				});
				expect(result.outputSchemaUpdated).toEqual(["output_ds"]);
				expect(result.outputSchemaUpdateError).toBeUndefined();
			},
		);

		expect(requests).toEqual([
			"POST /public/api/projects/TEST/recipes/",
			"GET /public/api/projects/TEST/recipes/sync_output_ds/schema-update",
			"POST /public/api/projects/TEST/recipes/sync_output_ds/actions/updateOutputSchema",
		]);
		expect(applied).toEqual([
			{
				computableType: "DATASET",
				computableId: "output_ds",
				newSchema: { columns: computedColumns, userModified: true },
			},
		]);
	});

	it("never replaces an existing output schema it did not create", async () => {
		const requests: string[] = [];
		const applied: Array<Record<string, unknown>> = [];
		await withRecipeServer(
			schemaUpdateServer(
				[
					{
						type: "DATASET",
						datasetName: "output_ds",
						previousSchemaWasEmpty: false,
						incompatibilities: ["Different number of columns"],
						newSchema: { columns: computedColumns },
					},
				],
				requests,
				applied,
			),
			async (url) => {
				const result = await createClient(url).recipes.create({
					type: "sync",
					inputDatasets: ["input_ds"],
					outputDataset: "output_ds",
				});
				expect(result.outputSchemaUpdated).toBeUndefined();
			},
		);
		expect(applied).toEqual([]);
	});

	it("keeps the created recipe and reports why DSS could not compute the output schema", async () => {
		const requests: string[] = [];
		const applied: Array<Record<string, unknown>> = [];
		await withRecipeServer(schemaUpdateServer([], requests, applied, 400), async (url) => {
			const result = await createClient(url).recipes.create({
				type: "sync",
				inputDatasets: ["input_ds"],
				outputDataset: "output_ds",
			});
			expect(result.recipeName).toBe("sync_output_ds");
			expect(result.outputSchemaUpdateError).toContain("Input dataset has no schema");
		});
		expect(applied).toEqual([]);
	});

	it("does not ask DSS for output schemas of code recipes", async () => {
		const requests: string[] = [];

		await withRecipeServer(
			(req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}`);

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					sendJson(res, { name: "python_output_ds" });
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.create({
					type: "python",
					inputDatasets: ["input_ds"],
					outputDataset: "output_ds",
				});

				expect(result).toEqual({
					recipeName: "python_output_ds",
					type: "python",
					createdDatasets: [],
					joinConfigured: false,
					outputProvisioningFallbackUsed: false,
				});
			},
		);

		expect(requests).toEqual(["POST /public/api/projects/TEST/recipes/"]);
	});

	it("creates managed-folder output recipes through a temporary dataset and patches the output", async () => {
		const requests: string[] = [];
		let tempDatasetBody: Record<string, unknown> | undefined;
		let recipeCreateBody: Record<string, unknown> | undefined;
		let recipeUpdateBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}`);

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [
						{
							name: "input_ds",
							type: "Filesystem",
							params: { connection: "s3_conn" },
							managed: true,
						},
					]);
					return;
				}

				if (
					req.method === "POST" &&
					url.pathname === "/public/api/projects/TEST/datasets/managed"
				) {
					tempDatasetBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					res.statusCode = 204;
					res.end();
					return;
				}

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					recipeCreateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { name: "python_FOLDERID" });
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/python_FOLDERID"
				) {
					sendJson(res, {
						recipe: {
							name: "python_FOLDERID",
							type: "python",
							outputs: {
								main: {
									items: [{ ref: "python_FOLDERID_folder_output_marker", appendMode: false }],
								},
							},
						},
					});
					return;
				}

				if (
					req.method === "PUT" &&
					url.pathname === "/public/api/projects/TEST/recipes/python_FOLDERID"
				) {
					recipeUpdateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}

				if (
					req.method === "DELETE" &&
					url.pathname === "/public/api/projects/TEST/datasets/python_FOLDERID_folder_output_marker"
				) {
					sendJson(res, { ok: true });
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.create({
					type: "python",
					inputDatasets: ["input_ds"],
					outputFolder: "FOLDERID",
					outputConnection: "s3_conn",
				});

				expect(result).toEqual({
					recipeName: "python_FOLDERID",
					type: "python",
					createdDatasets: [],
					joinConfigured: false,
					outputProvisioningFallbackUsed: false,
					outputFolder: "FOLDERID",
					temporaryOutputDataset: "python_FOLDERID_folder_output_marker",
					temporaryOutputDatasetDeleted: true,
				});
			},
		);

		expect(requests).toEqual([
			"GET /public/api/projects/TEST/datasets/",
			"POST /public/api/projects/TEST/datasets/managed",
			"POST /public/api/projects/TEST/recipes/",
			"GET /public/api/projects/TEST/recipes/python_FOLDERID",
			"PUT /public/api/projects/TEST/recipes/python_FOLDERID",
			"DELETE /public/api/projects/TEST/datasets/python_FOLDERID_folder_output_marker",
		]);
		expect(tempDatasetBody).toEqual({
			name: "python_FOLDERID_folder_output_marker",
			creationSettings: { connectionId: "s3_conn" },
		});
		expect(recipeCreateBody).toMatchObject({
			recipePrototype: {
				outputs: {
					main: {
						items: [{ ref: "python_FOLDERID_folder_output_marker", appendMode: false }],
					},
				},
			},
		});
		expect(recipeUpdateBody).toMatchObject({
			recipe: {
				outputs: {
					main: {
						items: [{ ref: "FOLDERID", appendMode: false }],
					},
				},
			},
		});
	});

	it("configures exact joins on the recipe name DSS returns", async () => {
		const requests: string[] = [];
		let createBody: Record<string, unknown> | undefined;
		let updateBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}`);

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					createBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					// DSS may rename on creation; follow-up calls must use the returned name.
					sendJson(res, { name: "compute_joined_ds" });
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/compute_joined_ds"
				) {
					sendJson(res, {
						serverOwned: { revision: 7 },
						recipe: {
							name: "compute_joined_ds",
							type: "join",
							versionTag: { versionNumber: 4 },
							customRecipeField: "preserve-me",
						},
						payload: JSON.stringify({
							selectedColumns: ["existing_column"],
							virtualInputs: [
								{ preFilter: { enabled: true }, customInputField: "left" },
								{ outputColumnsSelectionMode: "MANUAL", customInputField: "right" },
							],
						}),
					});
					return;
				}

				if (
					req.method === "PUT" &&
					url.pathname === "/public/api/projects/TEST/recipes/compute_joined_ds"
				) {
					updateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/compute_joined_ds/schema-update"
				) {
					sendJson(res, { totalIncompatibilities: 0, computables: [] });
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.create({
					type: "join",
					inputDatasets: ["left_ds", "right_ds"],
					outputDataset: "joined_ds",
					joinOn: ["left_id=right_id", "shared_id"],
					joinType: "INNER",
				});

				expect(result).toMatchObject({
					recipeName: "compute_joined_ds",
					joinConfigured: true,
				});
			},
		);

		expect(requests).toEqual([
			"POST /public/api/projects/TEST/recipes/",
			"GET /public/api/projects/TEST/recipes/compute_joined_ds",
			"PUT /public/api/projects/TEST/recipes/compute_joined_ds",
			"GET /public/api/projects/TEST/recipes/compute_joined_ds/schema-update",
		]);
		expect(createBody).toMatchObject({
			recipePrototype: {
				type: "join",
				name: "join_joined_ds",
				inputs: {
					main: {
						items: [{ ref: "left_ds" }, { ref: "right_ds" }],
					},
				},
			},
		});
		expect(updateBody).toMatchObject({
			serverOwned: { revision: 7 },
			recipe: {
				name: "compute_joined_ds",
				type: "join",
				versionTag: { versionNumber: 4 },
				customRecipeField: "preserve-me",
				inputs: {
					main: {
						items: [{ ref: "left_ds" }, { ref: "right_ds" }],
					},
				},
				outputs: {
					main: {
						items: [{ ref: "joined_ds", appendMode: false }],
					},
				},
			},
		});

		const payload = JSON.parse(updateBody?.payload as string) as Record<string, unknown>;
		expect(payload.selectedColumns).toEqual(["existing_column"]);
		expect(payload.virtualInputs).toMatchObject([
			{ index: 0, preFilter: { enabled: true }, customInputField: "left" },
			{ index: 1, outputColumnsSelectionMode: "MANUAL", customInputField: "right" },
		]);
		expect(payload.joins).toEqual([
			{
				table1: 0,
				table2: 1,
				conditionsMode: "AND",
				type: "INNER",
				outerJoinOnTheLeft: false,
				on: [
					{
						column1: { name: "left_id", table: 0 },
						column2: { name: "right_id", table: 1 },
						type: "EQ",
					},
					{
						column1: { name: "shared_id", table: 0 },
						column2: { name: "shared_id", table: 1 },
						type: "EQ",
					},
				],
			},
		]);
	});

	it("creates fuzzy joins with virtual inputs and configures fuzzy matching on the skeleton", async () => {
		const requests: string[] = [];
		let createBody: Record<string, unknown> | undefined;
		let updateBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}`);

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					createBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { name: "fuzzyjoin_joined_ds" });
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/fuzzyjoin_joined_ds"
				) {
					sendJson(res, {
						serverOwned: { revision: 11 },
						recipe: {
							name: "fuzzyjoin_joined_ds",
							type: "fuzzyjoin",
							versionTag: { versionNumber: 6 },
							customRecipeField: "preserve-fuzzy",
						},
						payload: JSON.stringify({
							selectedColumns: ["fuzzy_existing"],
							virtualInputs: [
								{ preFilter: { enabled: true }, customInputField: "left" },
								{ outputColumnsSelectionMode: "MANUAL", customInputField: "right" },
							],
						}),
					});
					return;
				}

				if (
					req.method === "PUT" &&
					url.pathname === "/public/api/projects/TEST/recipes/fuzzyjoin_joined_ds"
				) {
					updateBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { ok: true });
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/fuzzyjoin_joined_ds/schema-update"
				) {
					sendJson(res, { totalIncompatibilities: 0, computables: [] });
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.create({
					type: "fuzzyjoin",
					inputDatasets: ["left_ds", "right_ds"],
					outputDataset: "joined_ds",
					joinType: "INNER",
					fuzzyOn: ["left_name=right_name"],
					fuzzyDistance: "DAMERAU_LEVENSHTEIN",
					fuzzyThreshold: 0.72,
					fuzzyNormalize: true,
				});

				expect(result).toMatchObject({
					recipeName: "fuzzyjoin_joined_ds",
					joinConfigured: true,
				});
			},
		);

		expect(requests).toEqual([
			"POST /public/api/projects/TEST/recipes/",
			"GET /public/api/projects/TEST/recipes/fuzzyjoin_joined_ds",
			"PUT /public/api/projects/TEST/recipes/fuzzyjoin_joined_ds",
			"GET /public/api/projects/TEST/recipes/fuzzyjoin_joined_ds/schema-update",
		]);
		expect(createBody).toMatchObject({
			recipePrototype: {
				type: "fuzzyjoin",
				name: "fuzzyjoin_joined_ds",
			},
			creationSettings: {
				virtualInputs: ["left_ds", "right_ds"],
			},
		});
		expect(createBody?.recipePrototype as Record<string, unknown> | undefined).not.toHaveProperty(
			"inputs",
		);
		expect(updateBody).toMatchObject({
			serverOwned: { revision: 11 },
			recipe: {
				name: "fuzzyjoin_joined_ds",
				type: "fuzzyjoin",
				versionTag: { versionNumber: 6 },
				customRecipeField: "preserve-fuzzy",
				inputs: {
					main: {
						items: [{ ref: "left_ds" }, { ref: "right_ds" }],
					},
				},
				outputs: {
					main: {
						items: [{ ref: "joined_ds", appendMode: false }],
					},
				},
			},
		});

		const payload = JSON.parse(updateBody?.payload as string) as {
			joins: Array<{
				on: Array<Record<string, unknown>>;
			}>;
			selectedColumns: string[];
			virtualInputs: Array<Record<string, unknown>>;
		};
		expect(payload.selectedColumns).toEqual(["fuzzy_existing"]);
		expect(payload.virtualInputs).toMatchObject([
			{ index: 0, preFilter: { enabled: true }, customInputField: "left" },
			{ index: 1, outputColumnsSelectionMode: "MANUAL", customInputField: "right" },
		]);
		expect(payload.joins).toHaveLength(1);
		expect(payload.joins[0]).toMatchObject({
			table1: 0,
			table2: 1,
			conditionsMode: "AND",
			type: "INNER",
		});
		expect(payload.joins[0]?.on).toEqual([
			{
				column1: { name: "left_name", table: 0 },
				column2: { name: "right_name", table: 1 },
				type: "EQ",
				fuzzyMatchDesc: {
					distanceType: "LEVENSHTEIN",
					threshold: 0.72,
				},
				normaliseDesc: {
					caseInsensitive: true,
					normaliseText: true,
					unicodeCasting: true,
				},
			},
		]);
	});

	it("runs recipes by resolving managed-folder outputs", async () => {
		const requests: string[] = [];
		let buildRequestBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}${url.search}`);

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/compute_FOLDERID"
				) {
					sendJson(res, {
						recipe: {
							name: "compute_FOLDERID",
							type: "python",
							outputs: {
								main: {
									items: [{ ref: "Exports", appendMode: false }],
								},
							},
						},
					});
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, []);
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, [{ id: "FOLDERID", name: "Exports", type: "Filesystem" }]);
					return;
				}

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/jobs/") {
					buildRequestBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { id: "job-folder" });
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/jobs/job-folder/") {
					sendJson(res, {
						baseStatus: {
							def: { id: "job-folder", type: "MANAGED_FOLDER_BUILD" },
							state: "DONE",
						},
						globalState: { done: 1, failed: 0, running: 0, total: 1 },
					});
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/jobs/job-folder/log/"
				) {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/plain");
					res.end(">>> DONE: 19 experiments\n");
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.run("compute_FOLDERID", {
					includeLogs: true,
					pollIntervalMs: 1,
					timeoutMs: 5_000,
				});

				expect(result).toMatchObject({
					recipeName: "compute_FOLDERID",
					success: true,
					jobId: "job-folder",
					state: "DONE",
					type: "MANAGED_FOLDER_BUILD",
					outputs: [
						{
							ref: "Exports",
							role: "main",
							id: "FOLDERID",
							type: "MANAGED_FOLDER",
							projectKey: "TEST",
						},
					],
					log: ">>> DONE: 19 experiments\n",
				});
			},
		);

		expect(buildRequestBody).toEqual({
			outputs: [
				{
					projectKey: "TEST",
					id: "FOLDERID",
					type: "MANAGED_FOLDER",
					targetManagedFolderProjectKey: "TEST",
					targetManagedFolder: "FOLDERID",
					targetPartition: "NP",
				},
			],
			type: "NON_RECURSIVE_FORCED_BUILD",
		});
		expect(requests).toContain("GET /public/api/projects/TEST/recipes/compute_FOLDERID");
		expect(requests).toContain("GET /public/api/projects/TEST/datasets/");
		expect(requests).toContain("GET /public/api/projects/TEST/managedfolders/");
		const jobRequests = requests.filter(
			(request) =>
				request.startsWith("POST /public/api/projects/TEST/jobs/") ||
				request.startsWith("GET /public/api/projects/TEST/jobs/job-folder"),
		);
		expect(jobRequests).toEqual([
			"POST /public/api/projects/TEST/jobs/",
			"GET /public/api/projects/TEST/jobs/job-folder/",
			"GET /public/api/projects/TEST/jobs/job-folder/log/",
		]);
	});

	it("waits for summaries and propagates dataset partitions", async () => {
		const requests: string[] = [];
		let buildRequestBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}${url.search}`);

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/compute_output"
				) {
					sendJson(res, {
						recipe: {
							name: "compute_output",
							type: "python",
							outputs: {
								main: {
									items: [{ ref: "output_dataset", appendMode: false }],
								},
							},
						},
					});
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [{ name: "output_dataset", type: "Filesystem" }]);
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, []);
					return;
				}

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/jobs/") {
					buildRequestBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { id: "job-summary" });
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/jobs/job-summary/"
				) {
					sendJson(res, {
						baseStatus: {
							def: { id: "job-summary", type: "DATASET_BUILD" },
							state: "DONE",
						},
						globalState: { done: 1, failed: 0, running: 0, total: 1 },
					});
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/jobs/job-summary/log/"
				) {
					res.statusCode = 200;
					res.setHeader("Content-Type", "text/plain");
					res.end("first line\nsecond line\n");
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.run("compute_output", {
					summary: true,
					maxLogLines: 1,
					partition: "P1",
				});

				expect(result).toMatchObject({
					recipeName: "compute_output",
					success: true,
					jobId: "job-summary",
					state: "DONE",
					logSummary: { state: "DONE", lineCount: 2 },
				});
				expect(result.logSummary).not.toHaveProperty("lines");
				expect(result).not.toHaveProperty("log");
			},
		);

		expect(buildRequestBody).toEqual({
			outputs: [
				{
					projectKey: "TEST",
					id: "output_dataset",
					type: "DATASET",
					partition: "P1",
				},
			],
			type: "NON_RECURSIVE_FORCED_BUILD",
		});
		expect(
			requests.filter((request) => request.startsWith("POST /public/api/projects/TEST/jobs/")),
		).toEqual(["POST /public/api/projects/TEST/jobs/"]);
		expect(requests).toContain("GET /public/api/projects/TEST/jobs/job-summary/log/");
	});

	it("builds evaluation recipe outputs as dataset plus model-evaluation-store targets", async () => {
		// Evaluation recipes declare their store under the "evaluationStore" role.
		// The official client treats the store as a first-class job target
		// (recipe.py run object_type_map: COMPUTABLE_MODEL_EVALUATION_STORE ->
		// MODEL_EVALUATION_STORE), so the store must be sent as its own typed
		// output — a dataset/folder-only resolution would fail it as "not found".
		let buildRequestBody: Record<string, unknown> | undefined;

		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/eval_recipe"
				) {
					sendJson(res, {
						recipe: {
							name: "eval_recipe",
							type: "evaluation",
							inputs: {
								main: { items: [{ ref: "scored_dataset" }] },
								model: { items: [{ ref: "saved-model-id" }] },
							},
							outputs: {
								main: { items: [{ ref: "eval_output", appendMode: false }] },
								evaluationStore: { items: [{ ref: "store-1", appendMode: false }] },
							},
						},
					});
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [{ name: "eval_output", type: "Filesystem" }]);
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, []);
					return;
				}

				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/jobs/") {
					buildRequestBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { id: "job-eval" });
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.run("eval_recipe");

				expect(result).toMatchObject({ recipeName: "eval_recipe", jobId: "job-eval" });
			},
		);

		expect(buildRequestBody).toEqual({
			outputs: [
				{ projectKey: "TEST", id: "eval_output", type: "DATASET" },
				{ projectKey: "TEST", id: "store-1", type: "MODEL_EVALUATION_STORE" },
			],
			type: "NON_RECURSIVE_FORCED_BUILD",
		});
	});
});

describe("RecipesResource.updateSchema", () => {
	const computables = [
		{
			type: "DATASET",
			datasetName: "was_empty",
			previousSchemaWasEmpty: true,
			incompatibilities: ["The existing schema is empty"],
			newSchema: { columns: [{ name: "id", type: "bigint" }] },
		},
		{
			type: "DATASET",
			datasetName: "drifted",
			previousSchemaWasEmpty: false,
			incompatibilities: ["Different number of columns"],
			newSchema: {
				columns: [
					{ name: "id", type: "bigint" },
					{ name: "total", type: "double" },
				],
			},
		},
		{
			type: "DATASET",
			datasetName: "in_sync",
			previousSchemaWasEmpty: false,
			incompatibilities: [],
			newSchema: { columns: [{ name: "id", type: "bigint" }] },
		},
	];

	async function runUpdateSchema(
		recipeType: string,
		opts: { derivedOutputs?: string[]; dryRun?: boolean },
	) {
		const requests: string[] = [];
		const appliedIds: unknown[] = [];
		let result: RecipeUpdateSchemaResult | undefined;
		let failure: unknown;
		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				requests.push(`${req.method} ${url.pathname}`);
				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/recipes/agg") {
					sendJson(res, { recipe: { name: "agg", type: recipeType } });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/agg/schema-update"
				) {
					sendJson(res, { totalIncompatibilities: 2, computables, recipeChanges: [] });
					return;
				}
				if (
					req.method === "POST" &&
					url.pathname === "/public/api/projects/TEST/recipes/agg/actions/updateOutputSchema"
				) {
					const body = JSON.parse(await readBody(req)) as Record<string, unknown>;
					appliedIds.push(body.computableId);
					sendJson(res, { hasAnyProblem: false, datasetsNeedingAction: [] });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				try {
					result = await createClient(url).recipes.updateSchema("agg", opts);
				} catch (error) {
					failure = error;
				}
			},
		);
		return { requests, appliedIds, result, failure };
	}

	it("writes every differing output schema and leaves matching ones alone", async () => {
		const { appliedIds, result } = await runUpdateSchema("grouping", {});
		expect(appliedIds).toEqual(["was_empty", "drifted"]);
		expect(result).toMatchObject({
			updated: ["was_empty", "drifted"],
			pending: [],
			unchanged: ["in_sync"],
			totalIncompatibilities: 2,
		});
	});

	it("derivedOutputs writes listed and empty outputs and keeps other schemas pending", async () => {
		const { appliedIds, result } = await runUpdateSchema("join", { derivedOutputs: [] });
		expect(appliedIds).toEqual(["was_empty"]);
		expect(result).toMatchObject({ updated: ["was_empty"], pending: ["drifted"] });

		const listed = await runUpdateSchema("join", { derivedOutputs: ["drifted"] });
		expect(listed.appliedIds).toEqual(["was_empty", "drifted"]);
		expect(listed.result).toMatchObject({ pending: [] });
	});

	it("dryRun writes nothing and lists what would change", async () => {
		const { appliedIds, result } = await runUpdateSchema("shaker", { dryRun: true });
		expect(appliedIds).toEqual([]);
		expect(result).toMatchObject({ updated: [], pending: ["was_empty", "drifted"] });
	});

	it("rejects code recipes before asking DSS to compute a schema", async () => {
		const { requests, failure } = await runUpdateSchema("python", {});
		expect(failure).toBeInstanceOf(ClientValidationError);
		expect(requests).toEqual(["GET /public/api/projects/TEST/recipes/agg"]);
	});
});

describe("RecipesResource.validateGraph", () => {
	it("reports missing and ambiguous recipe graph references", async () => {
		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/compute_orders"
				) {
					sendJson(res, {
						recipe: {
							name: "compute_orders",
							type: "python",
							inputs: {
								main: { items: [{ ref: "missing_input" }, { ref: "orders" }] },
							},
							outputs: {
								main: { items: [{ ref: "ambiguous" }, { ref: "missing_output" }] },
							},
						},
					});
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/datasets/") {
					sendJson(res, [{ name: "orders" }, { name: "ambiguous" }]);
					return;
				}

				if (req.method === "GET" && url.pathname === "/public/api/projects/TEST/managedfolders/") {
					sendJson(res, [{ id: "folder-id", name: "ambiguous" }]);
					return;
				}

				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/evaluationstores/"
				) {
					sendJson(res, [{ id: "store-1", name: "store" }]);
					return;
				}

				res.statusCode = 404;
				res.end("unexpected request");
			},
			async (url) => {
				const client = createClient(url);
				const result = await client.recipes.validateGraph("compute_orders");

				expect(result).toMatchObject({
					valid: false,
					recipeName: "compute_orders",
					projectKey: "TEST",
					ambiguousOutputs: ["ambiguous"],
					missingInputs: [{ ref: "missing_input", role: "main", exists: false }],
					missingOutputs: [
						{ ref: "ambiguous", role: "main", exists: false },
						{ ref: "missing_output", role: "main", exists: false },
					],
				});
				expect(result.warnings).toContain(
					'Output "ambiguous" matches both a dataset and a managed folder; declare an explicit output type.',
				);
				expect(result.warnings).toContain(
					'Declared input "missing_input" was not found in project "TEST".',
				);
			},
		);
	});
});

describe("RecipesResource.metadata", () => {
	it("gets and replaces recipe metadata through the metadata endpoints", async () => {
		const requests: Array<{ method: string; url: string; body?: unknown }> = [];
		const current = { label: "recipe_name", tags: ["tag1", "tag2"] };
		const replacement = { label: "renamed", tags: ["clean"], description: "kept" };

		await withRecipeServer(
			async (req, res) => {
				const method = req.method ?? "";
				const url = req.url ?? "";
				if (
					method === "GET" &&
					url === "/public/api/projects/TEST/recipes/compute%20orders/metadata"
				) {
					requests.push({ method, url });
					sendJson(res, current);
					return;
				}
				if (
					method === "PUT" &&
					url === "/public/api/projects/TEST/recipes/compute%20orders/metadata"
				) {
					requests.push({ method, url, body: JSON.parse(await readBody(req)) });
					sendJson(res, replacement);
					return;
				}
				res.statusCode = 404;
				res.end(`${method} ${url}`);
			},
			async (url) => {
				const client = createClient(url);
				await expect(client.recipes.metadata("compute orders")).resolves.toEqual(current);
				await expect(
					client.recipes.setMetadata("compute orders", replacement),
				).resolves.toBeUndefined();
			},
		);

		expect(requests).toEqual([
			{
				method: "GET",
				url: "/public/api/projects/TEST/recipes/compute%20orders/metadata",
			},
			{
				method: "PUT",
				url: "/public/api/projects/TEST/recipes/compute%20orders/metadata",
				body: replacement,
			},
		]);
	});

	it("replaces recipe metadata verbatim, dropping fields absent from the payload", async () => {
		let putBody: unknown;
		await withRecipeServer(
			async (req, res) => {
				if (req.method === "PUT" && req.url === "/public/api/projects/TEST/recipes/r1/metadata") {
					putBody = JSON.parse(await readBody(req));
					sendJson(res, { label: "kept" });
					return;
				}
				res.statusCode = 404;
				res.end();
			},
			async (url) => {
				const client = createClient(url);
				// Caller GET-ed {label, tags, custom} and intentionally removes tags/custom.
				await client.recipes.setMetadata("r1", { label: "kept" });
			},
		);

		expect(putBody).toEqual({ label: "kept" });
	});
});

function stepTypes(stepOrder: string[]): unknown[] {
	return prepareSteps({
		type: "shaker",
		rename: ["a=b"],
		formula: "c=a + 1",
		dropColumns: ["d"],
		stepOrder,
	}).map((step) => step.type);
}

function warnings(opts: Record<string, unknown>) {
	return recipeCreateWarnings({ type: "shaker", ...opts });
}

describe("recipe create payload builders", () => {
	it("sets grouping keys, aggregate flags, and the first/last ordering column on DSS's values", () => {
		const config = groupingPayloadConfig({
			type: "grouping",
			groupBy: ["category"],
			aggregate: ["amount:sum+AVG", "name:first"],
			orderBy: "day",
		});
		const payload = applyGroupingPayload(
			{
				keys: [],
				globalCount: true,
				values: [
					{ column: "amount", sum: false, avg: false },
					{ column: "name", first: false },
				],
			},
			config!,
		);
		// Aggregates given: the output holds the keys and those aggregates, no implicit count.
		expect(payload).toEqual({
			keys: [{ column: "category" }],
			globalCount: false,
			values: [
				{ column: "amount", sum: true, avg: true },
				{ column: "name", first: true, orderColumn: "day" },
			],
		});
		const keysOnly = applyGroupingPayload(
			{ keys: [], globalCount: true, values: [] },
			groupingPayloadConfig({ type: "grouping", groupBy: ["category"] })!,
		);
		expect(keysOnly.globalCount).toBe(true);
	});

	it("rejects unknown aggregates and first/last without an ordering column", () => {
		expect(() => groupingPayloadConfig({ type: "grouping", aggregate: ["amount:mean"] })).toThrow(
			"--aggregate",
		);
		expect(() => groupingPayloadConfig({ type: "grouping", aggregate: ["name:last"] })).toThrow(
			"--order-by",
		);
	});

	it("builds prepare steps in a fixed order that later steps can rely on", () => {
		const steps = prepareSteps({
			type: "shaker",
			keepColumns: ["label"],
			filter: 'category != "c"',
			formula: "double=amount * 2",
			rename: ["name=label"],
			fillEmpty: ["amount=0"],
			dropColumns: ["day"],
		});
		expect(steps.map((step) => [step.type, step.params])).toEqual([
			["ColumnRenamer", { renamings: [{ from: "name", to: "label" }] }],
			["FillEmptyWithValue", { appliesTo: "SINGLE_COLUMN", columns: ["amount"], value: "0" }],
			["CreateColumnWithGREL", { column: "double", expression: "amount * 2" }],
			["FilterOnCustomFormula", { expression: 'category != "c"', action: "KEEP_ROW" }],
			["ColumnsSelector", { appliesTo: "COLUMNS", columns: ["day"], keep: false }],
			["ColumnsSelector", { appliesTo: "COLUMNS", columns: ["label"], keep: true }],
		]);
	});

	it("maps type prepare to shaker and refuses builder flags on other recipe types", () => {
		expect(buildRecipeCreateRequest({ type: "prepare", outputDataset: "out" }, "P").type).toBe(
			"shaker",
		);
		expect(() =>
			buildRecipeCreateRequest({ type: "sync", outputDataset: "out", groupBy: ["a"] }, "P"),
		).toThrow("--type grouping");
		expect(() =>
			buildRecipeCreateRequest({ type: "grouping", outputDataset: "out", rename: ["a=b"] }, "P"),
		).toThrow("--type prepare");
	});

	it("orders prepare steps by stepOrder, appending groups it leaves out in the default order", () => {
		expect(stepTypes(["formula", "rename"])).toEqual([
			"CreateColumnWithGREL",
			"ColumnRenamer",
			"ColumnsSelector",
		]);
		expect(stepTypes(["dropColumns"])).toEqual([
			"ColumnsSelector",
			"ColumnRenamer",
			"CreateColumnWithGREL",
		]);
		expect(() => stepTypes(["bogus"])).toThrow("stepOrder");
	});

	it("warns when a formula or filter running after a rename still names a renamed-away column", () => {
		expect(warnings({ rename: ["old=new"], formula: "x=old * 2" })).toMatchObject([
			{
				code: "recipe_formula_uses_renamed_column",
				flag: "--formula",
				columns: [{ renamed: "old", to: "new" }],
			},
		]);
		expect(warnings({ rename: ["old=new"], formula: "x=val('old') * 2" }).length).toBe(1);
		expect(warnings({ rename: ["old=new"], filter: "old > 1" })).toMatchObject([
			{ code: "recipe_formula_uses_renamed_column", flag: "--filter" },
		]);
		// Flag order puts the formula first: the old name is still valid.
		expect(
			warnings({ rename: ["old=new"], formula: "x=old * 2", stepOrder: ["formula", "rename"] }),
		).toEqual([]);
	});

	it("does not warn for new names, substrings, string literals, method names, or swapped renames", () => {
		expect(warnings({ rename: ["old=new"], formula: "x=new * 2" })).toEqual([]);
		expect(warnings({ rename: ["old=new"], formula: "x=older + gold + old_2" })).toEqual([]);
		expect(warnings({ rename: ["old=new"], formula: "x=concat(\"old\", 'old')" })).toEqual([]);
		expect(warnings({ rename: ["old=new"], formula: "x=name.old + old(1)" })).toEqual([]);
		expect(warnings({ rename: ["a=b", "b=a"], formula: "x=a + b" })).toEqual([]);
		expect(warnings({ formula: "x=old" })).toEqual([]);
	});

	it("creates virtual-input recipes from creationSettings.virtualInputs, as dataikuapi does", () => {
		for (const type of ["vstack", "join", "fuzzyjoin", "geojoin", "generate_features"]) {
			const request = buildRecipeCreateRequest(
				{
					type,
					inputDatasets: ["samples", "equipment"],
					outputDataset: "stacked",
				},
				"P",
			);
			expect(request.creationSettings.virtualInputs, type).toEqual(["samples", "equipment"]);
		}
		for (const type of ["sync", "grouping", "python", "shaker"]) {
			const request = buildRecipeCreateRequest(
				{
					type,
					inputDatasets: ["samples"],
					outputDataset: "out",
				},
				"P",
			);
			expect(request.creationSettings, type).not.toHaveProperty("virtualInputs");
		}
	});

	it("sends vstack inputs as virtualInputs and reports the recipe name DSS chose", async () => {
		let createBody: Record<string, unknown> | undefined;
		await withRecipeServer(
			async (req, res) => {
				const url = new URL(req.url ?? "/", "http://localhost");
				if (req.method === "POST" && url.pathname === "/public/api/projects/TEST/recipes/") {
					createBody = JSON.parse(await readBody(req)) as Record<string, unknown>;
					sendJson(res, { name: "stack_samples_1" });
					return;
				}
				if (
					req.method === "GET" &&
					url.pathname === "/public/api/projects/TEST/recipes/stack_samples_1/schema-update"
				) {
					sendJson(res, { totalIncompatibilities: 0, computables: [] });
					return;
				}
				res.statusCode = 404;
				res.end("unexpected");
			},
			async (url) => {
				const result = await createClient(url).recipes.create({
					type: "vstack",
					name: "stack_samples",
					inputDatasets: ["samples", "equipment"],
					outputDataset: "stacked",
				});
				expect(result.recipeName).toBe("stack_samples_1");
				expect(result.requestedName).toBe("stack_samples");
			},
		);
		const settings = createBody?.creationSettings as { virtualInputs?: string[] } | undefined;
		expect(settings?.virtualInputs).toEqual(["samples", "equipment"]);
	});
});
