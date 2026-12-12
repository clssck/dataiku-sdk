import { describe, expect, it, } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse, } from "node:http";
import { type AddressInfo, } from "node:net";
import { DataikuClient, } from "../src/client.js";
import { ClientValidationError, DataikuError, } from "../src/errors.js";

interface Seen {
	method: string;
	url: string;
	body: string;
}

async function withDss(
	respond: (req: IncomingMessage, res: ServerResponse,) => void,
	run: (client: DataikuClient, seen: Seen[], warnings: string[],) => Promise<void>,
): Promise<void> {
	const seen: Seen[] = [];
	const warnings: string[] = [];
	const server = createServer((req, res,) => {
		let body = "";
		req.on("data", (chunk: Buffer,) => body += chunk.toString(),);
		req.on("end", () => {
			seen.push({ method: req.method ?? "", url: req.url ?? "", body, },);
			respond(req, res,);
		},);
	},);
	const listening = Promise.withResolvers<void>();
	server.listen(0, "127.0.0.1", () => listening.resolve(),);
	await listening.promise;
	const { port, } = server.address() as AddressInfo;
	try {
		await run(
			new DataikuClient({
				url: `http://127.0.0.1:${port}`,
				apiKey: "k",
				projectKey: "TEST",
				retryMaxAttempts: 1,
				onValidationWarning: (method,) => warnings.push(method,),
			},),
			seen,
			warnings,
		);
	} finally {
		const closed = Promise.withResolvers<void>();
		server.close(() => closed.resolve(),);
		server.closeAllConnections();
		await closed.promise;
	}
}

const json = (res: ServerResponse, body: unknown, status = 200,): void => {
	res.statusCode = status;
	res.setHeader("Content-Type", "application/json",);
	res.end(JSON.stringify(body,),);
};

describe("dataQuality.currentStatus", () => {
	it("reads GET .../data-quality/status and leaves status() on status-by-partition", async () => {
		await withDss(
			(req, res,) => json(res, req.url?.endsWith("/status",) ? "WARNING" : { NP: "OK", },),
			async (
				client,
				seen,
			) => {
				expect(await client.dataQuality.currentStatus("my ds", "P/K",),).toBe("WARNING",);
				expect(await client.dataQuality.status("my ds",),).toEqual({ NP: "OK", },);
				expect(seen.map((s,) => `${s.method} ${s.url}`,),).toEqual([
					"GET /public/api/projects/P%2FK/datasets/my%20ds/data-quality/status",
					"GET /public/api/projects/TEST/datasets/my%20ds/data-quality/status-by-partition",
				],);
			},
		);
	});

	it("rejects a non-string answer and warns on a string outside the documented values", async () => {
		for (const payload of [{ NP: "OK", }, ["OK",], null, 3,]) {
			await withDss((_req, res,) => json(res, payload,), async (client,) => {
				const error = await client.dataQuality.currentStatus("ds",).catch((e: unknown,) => e,);
				expect((error as DataikuError).category,).toBe("unexpected_response",);
			},);
		}
		await withDss((_req, res,) => json(res, "SOMETHING_NEW",), async (client, _seen, warnings,) => {
			const status: unknown = await client.dataQuality.currentStatus("ds",);
			expect(status,).toBe("SOMETHING_NEW",);
			expect(warnings,).toEqual(["dataQuality.currentStatus",],);
		},);
	});

	it("surfaces DSS 404 (no computed status or unknown dataset) as a DataikuError", async () => {
		await withDss(
			(_req, res,) => json(res, { message: "Dataiku instance not found", }, 404,),
			async (client,) => {
				const error = await client.dataQuality.currentStatus("ds",).catch((e: unknown,) => e,);
				expect(error,).toBeInstanceOf(DataikuError,);
				expect((error as DataikuError).status,).toBe(404,);
			},
		);
	});
});

describe("mlTasks.modelsSnippets", () => {
	const path = "/public/api/projects/TEST/models/lab/an%20a/task/models-snippets";

	it("sends GET with an empty body for every model, and the id filter as modelsIds", async () => {
		const snippets = { "A-TEST-an-task-s1-pp1-m1": { algorithm: "RIDGE_REGRESSION", }, };
		await withDss((_req, res,) => json(res, snippets,), async (client, seen,) => {
			expect(await client.mlTasks.modelsSnippets("an a", "task",),).toEqual(snippets,);
			expect(
				await client.mlTasks.modelsSnippets("an a", "task", { modelIds: ["m1", "m2",], },),
			).toEqual(snippets,);
			expect(seen,).toEqual([
				{ method: "GET", url: path, body: "{}", },
				{ method: "GET", url: path, body: '{"modelsIds":["m1","m2"]}', },
			],);
		},);
	});

	it("rejects invalid input before any request", async () => {
		await withDss((_req, res,) => json(res, {},), async (client, seen,) => {
			const bad: Array<() => Promise<unknown>> = [
				() => client.mlTasks.modelsSnippets("a", "t", { modelIds: [], },),
				() => client.mlTasks.modelsSnippets("a", "t", { modelIds: ["ok", " ",], },),
				() => client.mlTasks.modelsSnippets(" ", "t",),
				() => client.mlTasks.modelsSnippets("a", "",),
			];
			for (const call of bad) {
				expect(await call().catch((e: unknown,) => e,),).toBeInstanceOf(ClientValidationError,);
			}
			expect(seen,).toEqual([],);
		},);
	});

	it("refuses a 2xx answer that is not an object", async () => {
		for (const payload of [["x",], null, "oops",]) {
			await withDss((_req, res,) => json(res, payload,), async (client,) => {
				const error = await client.mlTasks.modelsSnippets("a", "t",).catch((e: unknown,) => e,);
				expect(error,).toBeInstanceOf(DataikuError,);
				expect((error as DataikuError).category,).toBe("unexpected_response",);
			},);
		}
	});

	it("passes DSS errors through without retrying", async () => {
		await withDss(
			(_req, res,) => json(res, { message: "No such task", }, 404,),
			async (client, seen,) => {
				const error = await client.mlTasks.modelsSnippets("a", "t",).catch((e: unknown,) => e,);
				expect((error as DataikuError).status,).toBe(404,);
				expect(seen,).toHaveLength(1,);
			},
		);
	});
});

describe("featureStore.listFeatureGroups", () => {
	it("lists from /public/api/feature-store/feature-groups, not the doc's /publicapi base", async () => {
		const groups = [
			{ projectKey: "P", name: "fg_a", },
			{ projectKey: "Q", name: "fg_b", extra: 1, },
		];
		await withDss((_req, res,) => json(res, groups,), async (client, seen, warnings,) => {
			expect(await client.featureStore.listFeatureGroups(),).toEqual(groups,);
			expect(seen,).toEqual([
				{ method: "GET", url: "/public/api/feature-store/feature-groups", body: "", },
			],);
			expect(warnings,).toEqual([],);
		},);
	});

	it("returns an empty list as is and refuses a non-array answer", async () => {
		await withDss((_req, res,) => json(res, [],), async (client,) => {
			expect(await client.featureStore.listFeatureGroups(),).toEqual([],);
		},);
		await withDss((_req, res,) => json(res, { items: [], },), async (client,) => {
			const error = await client.featureStore.listFeatureGroups().catch((e: unknown,) => e,);
			expect((error as DataikuError).category,).toBe("unexpected_response",);
		},);
	});

	it("warns, without dropping data, when an item lacks projectKey or name", async () => {
		await withDss(
			(_req, res,) => json(res, [{ name: "fg", },],),
			async (client, _seen, warnings,) => {
				const groups: unknown = await client.featureStore.listFeatureGroups();
				expect(groups,).toEqual([{ name: "fg", },],);
				expect(warnings,).toEqual(["featureStore.listFeatureGroups",],);
			},
		);
	});

	it("surfaces a permission error", async () => {
		await withDss((_req, res,) => json(res, { message: "no", }, 403,), async (client,) => {
			const error = await client.featureStore.listFeatureGroups().catch((e: unknown,) => e,);
			expect((error as DataikuError).status,).toBe(403,);
		},);
	});
});
