import { describe, expect, it } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { type AddressInfo } from "node:net";
import { DataikuClient } from "../src/client.js";
import { ClientValidationError } from "../src/errors.js";
import {
	comparisonUpdateBody,
	EvaluationComparisonsResource,
	ModelComparisonsResource,
} from "../src/resources/comparisons.js";

interface Seen {
	method: string;
	url: string;
	body: unknown;
}

async function withServer(
	respond: (seen: Seen) => unknown,
	run: (client: DataikuClient, seen: Seen[]) => Promise<void>,
): Promise<void> {
	const seen: Seen[] = [];
	const server = createServer((req: IncomingMessage, res: ServerResponse) => {
		let text = "";
		req.on("data", (chunk: Buffer) => {
			text += chunk.toString();
		});
		req.on("end", () => {
			const entry: Seen = {
				method: req.method ?? "GET",
				url: req.url ?? "",
				body: text ? JSON.parse(text) : undefined,
			};
			seen.push(entry);
			res.setHeader("Content-Type", "application/json");
			res.end(JSON.stringify(respond(entry)));
		});
	});
	await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
	const { port } = server.address() as AddressInfo;
	try {
		await run(
			new DataikuClient({
				url: `http://127.0.0.1:${port}`,
				apiKey: "test-key",
				projectKey: "DEFAULT",
				retryMaxAttempts: 1,
			}),
			seen,
		);
	} finally {
		await new Promise<void>((resolve) => server.close(() => resolve()));
	}
}

describe("model comparisons", () => {
	it("lists, gets, creates, updates and deletes on the item routes with encoded ids", async () => {
		await withServer(
			(seen) => {
				if (seen.method === "POST") return { id: "mc1", msg: "Created" };
				if (seen.method === "PUT") return { msg: "Updated" };
				if (seen.method === "GET" && seen.url.endsWith("/modelcomparisons/"))
					return [{ id: "mc1" }];
				return { id: "a/b c", projectKey: "P K", displayName: "n", predictionType: "REGRESSION" };
			},
			async (client, seen) => {
				expect(client.modelComparisons).toBeInstanceOf(ModelComparisonsResource);
				expect(await client.modelComparisons.list("P K")).toEqual([{ id: "mc1" }]);
				const current = await client.modelComparisons.get("a/b c", "P K");
				expect(
					await client.modelComparisons.create({
						displayName: "Churn",
						predictionType: "BINARY_CLASSIFICATION",
						comparedModels: ["S-P-SM-V1", "S-P-SM-V2"],
						projectKey: "P K",
					}),
				).toEqual({ id: "mc1", msg: "Created" });
				expect(
					await client.modelComparisons.update(
						"a/b c",
						{ ...current, displayName: "renamed" },
						"P K",
					),
				).toEqual({ msg: "Updated" });
				await client.modelComparisons.delete("a/b c", "P K");

				expect(seen.map((s) => `${s.method} ${s.url}`)).toEqual([
					"GET /public/api/projects/P%20K/modelcomparisons/",
					"GET /public/api/projects/P%20K/modelcomparisons/a%2Fb%20c",
					"POST /public/api/projects/P%20K/modelcomparisons/",
					"PUT /public/api/projects/P%20K/modelcomparisons/a%2Fb%20c",
					"DELETE /public/api/projects/P%20K/modelcomparisons/a%2Fb%20c",
				]);
				expect(seen[2].body).toEqual({
					projectKey: "P K",
					displayName: "Churn",
					predictionType: "BINARY_CLASSIFICATION",
					comparedModels: [{ refId: "S-P-SM-V1" }, { refId: "S-P-SM-V2" }],
				});
				expect(seen[3].body).toEqual({
					id: "a/b c",
					projectKey: "P K",
					displayName: "renamed",
					predictionType: "REGRESSION",
				});
			},
		);
	});

	it("rejects invalid input before any request", async () => {
		await withServer(
			() => ({}),
			async (client, seen) => {
				await expect(client.modelComparisons.get(" ")).rejects.toBeInstanceOf(
					ClientValidationError,
				);
				await expect(client.modelComparisons.delete("")).rejects.toBeInstanceOf(
					ClientValidationError,
				);
				await expect(
					client.modelComparisons.create({ displayName: "", predictionType: "REGRESSION" }),
				).rejects.toBeInstanceOf(ClientValidationError);
				await expect(
					client.modelComparisons.create({ displayName: "n", predictionType: " " }),
				).rejects.toBeInstanceOf(ClientValidationError);
				await expect(
					client.modelComparisons.create({
						displayName: "n",
						predictionType: "REGRESSION",
						comparedModels: ["ok", ""],
					}),
				).rejects.toBeInstanceOf(ClientValidationError);
				await expect(client.modelComparisons.update("mc1", { id: "other" })).rejects.toBeInstanceOf(
					ClientValidationError,
				);
				await expect(
					client.modelComparisons.update("mc1", { projectKey: "OTHER" }),
				).rejects.toBeInstanceOf(ClientValidationError);
				await expect(client.modelComparisons.update("mc1", [] as never)).rejects.toBeInstanceOf(
					ClientValidationError,
				);
				expect(seen).toEqual([]);
			},
		);
	});

	it("refuses a non-array list response instead of reporting an empty list", async () => {
		await withServer(
			() => ({ error: "oops" }),
			async (client) => {
				await expect(client.modelComparisons.list()).rejects.toThrow(/did not return an array/);
			},
		);
	});

	it("pins id and project into the update body", () => {
		expect(comparisonUpdateBody("mc1", "P", { displayName: "x" })).toEqual({
			displayName: "x",
			projectKey: "P",
			id: "mc1",
		});
	});
});

describe("evaluation comparisons", () => {
	it("round-trips the five operations, sending the type in both documented fields on create", async () => {
		await withServer(
			(seen) => {
				if (seen.method === "GET" && /evaluationcomparisons\/(\?.*)?$/.test(seen.url)) return [];
				if (seen.method === "POST") return { id: "ec1", msg: "Created" };
				if (seen.method === "PUT") return { msg: "Updated" };
				return { id: "ec1", modelTaskType: "LLM" };
			},
			async (client, seen) => {
				expect(client.evaluationComparisons).toBeInstanceOf(EvaluationComparisonsResource);
				await client.evaluationComparisons.list("P");
				await client.evaluationComparisons.list("P", ["LLM", "AGENT"]);
				await client.evaluationComparisons.create({
					displayName: "Evals",
					modelTaskType: "LLM",
					comparedModels: ["ME-P-S-E1"],
					projectKey: "P",
				});
				await client.evaluationComparisons.update("ec1", { id: "ec1", displayName: "x" }, "P");
				await client.evaluationComparisons.delete("ec1", "P");
				expect(seen.map((s) => `${s.method} ${s.url}`)).toEqual([
					"GET /public/api/projects/P/evaluationcomparisons/",
					"GET /public/api/projects/P/evaluationcomparisons/?modelTaskTypes=LLM&modelTaskTypes=AGENT",
					"POST /public/api/projects/P/evaluationcomparisons/",
					"PUT /public/api/projects/P/evaluationcomparisons/ec1",
					"DELETE /public/api/projects/P/evaluationcomparisons/ec1",
				]);
				expect(seen[2].body).toEqual({
					projectKey: "P",
					displayName: "Evals",
					modelTaskType: "LLM",
					predictionType: "LLM",
					comparedModels: [{ refId: "ME-P-S-E1" }],
				});
				expect(seen[3].body).toEqual({ id: "ec1", projectKey: "P", displayName: "x" });
			},
		);
	});

	it("rejects invalid input before any request", async () => {
		await withServer(
			() => ({}),
			async (client, seen) => {
				await expect(client.evaluationComparisons.list("P", [])).rejects.toBeInstanceOf(
					ClientValidationError,
				);
				await expect(client.evaluationComparisons.list("P", ["LLM", " "])).rejects.toBeInstanceOf(
					ClientValidationError,
				);
				await expect(
					client.evaluationComparisons.create({ displayName: "n", modelTaskType: "" }),
				).rejects.toBeInstanceOf(ClientValidationError);
				await expect(client.evaluationComparisons.get("")).rejects.toBeInstanceOf(
					ClientValidationError,
				);
				await expect(
					client.evaluationComparisons.update("ec1", { id: "ec2" }),
				).rejects.toBeInstanceOf(ClientValidationError);
				expect(seen).toEqual([]);
			},
		);
	});
});
