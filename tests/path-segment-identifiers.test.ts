import { describe, expect, it, } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse, } from "node:http";
import { type AddressInfo, } from "node:net";
import { DataikuClient, } from "../src/client.js";
import { ClientValidationError, } from "../src/errors.js";
import { requirePathSegment, } from "../src/resources/base.js";
import { globalTagEndpoint, globalTagTagsEndpoint, } from "../src/resources/global-tags.js";
import { cliEnv, dss, dssFailure, sendJson, withCliServer, } from "./cli/_harness.js";

const DOT_SEGMENTS = [".", "..",] as const;
const MESSAGE = /must not be \\*"\.\\*" or \\*"\.\.\\*"/;
const TAGS = "/public/api/admin/global-tag-categories";

async function withSdk(
	run: (client: DataikuClient, seen: string[],) => Promise<void>,
): Promise<void> {
	const seen: string[] = [];
	const server = createServer((req: IncomingMessage, res: ServerResponse,) => {
		req.resume();
		seen.push(`${req.method ?? ""} ${req.url ?? ""}`,);
		res.setHeader("Content-Type", "application/json",);
		res.end("{}",);
	},);
	const listening = Promise.withResolvers<void>();
	server.listen(0, "127.0.0.1", () => listening.resolve(),);
	await listening.promise;
	const { port, } = server.address() as AddressInfo;
	try {
		await run(
			new DataikuClient({ url: `http://127.0.0.1:${String(port,)}`, apiKey: "k", projectKey: "P", },),
			seen,
		);
	} finally {
		const closed = Promise.withResolvers<void>();
		server.close(() => closed.resolve(),);
		await closed.promise;
	}
}

async function expectNoRequest(
	run: (client: DataikuClient,) => Promise<unknown>,
	message: RegExp = MESSAGE,
): Promise<void> {
	await withSdk(async (client, seen,) => {
		const error = await run(client,).catch((e: unknown,) => e,);
		expect(error,).toBeInstanceOf(ClientValidationError,);
		expect((error as Error).message,).toMatch(message,);
		expect(seen,).toEqual([],);
	},);
}

describe("requirePathSegment", () => {
	it("refuses exactly the URL dot-segments and empty values, and keeps ordinary dotted names", () => {
		for (const bad of DOT_SEGMENTS) expect(() => requirePathSegment(bad, "id",),).toThrow(MESSAGE,);
		for (const bad of ["", "  ", undefined, null, 5,]) {
			expect(() => requirePathSegment(bad, "id",),).toThrow(/non-empty string/,);
		}
		for (const ok of ["a.b", "..x", "x..", ".hidden", "v1.2", "...", " . ",]) {
			expect(requirePathSegment(ok, "id",),).toBe(ok,);
		}
	});
});

describe("global tag SDK identifiers", () => {
	it("rejects dot-segment categories and tags on every route before any request", async () => {
		for (const dot of DOT_SEGMENTS) {
			await expectNoRequest((c,) => c.globalTags.getCategory(dot,),);
			await expectNoRequest((c,) => c.globalTags.updateCategory(dot, { name: "x", },),);
			await expectNoRequest((c,) => c.globalTags.deleteCategory(dot,),);
			await expectNoRequest((c,) => c.globalTags.createTag(dot, { name: "t", },),);
			await expectNoRequest((c,) => c.globalTags.getTag(dot, "t",),);
			await expectNoRequest((c,) => c.globalTags.getTag("d", dot,),);
			await expectNoRequest((c,) => c.globalTags.updateTag("d", dot, { color: "#000000", },),);
			await expectNoRequest((c,) => c.globalTags.deleteTag("d", dot,),);
			// A dot-segment name in a body would become an unaddressable category/tag.
			await expectNoRequest((c,) => c.globalTags.createCategory({ name: dot, },),);
			await expectNoRequest((c,) => c.globalTags.updateCategory("d", { name: dot, },),);
			await expectNoRequest((c,) => c.globalTags.createTag("d", { name: dot, },),);
			await expectNoRequest((c,) => c.globalTags.updateTag("d", "t", { name: dot, },),);
		}
	});

	it("never turns a missing tag name into the tags collection", async () => {
		for (const missing of [undefined, null, "", "  ",]) {
			await expectNoRequest((c,) => c.globalTags.getTag("d", missing as never,), /tagName/,);
			await expectNoRequest(
				(c,) => c.globalTags.updateTag("d", missing as never, { color: "#000000", },),
				/tagName/,
			);
			await expectNoRequest((c,) => c.globalTags.deleteTag("d", missing as never,), /tagName/,);
			expect(() => globalTagEndpoint("d", missing,),).toThrow(/tagName/,);
		}
		expect(() => Reflect.apply(globalTagEndpoint, undefined, ["d",],),).toThrow(/tagName/,);
		expect(globalTagTagsEndpoint("d",),).toBe(`${TAGS}/d/tags`,);
	});

	it("still addresses names that merely contain dots", async () => {
		await withSdk(async (client, seen,) => {
			await client.globalTags.getTag("a.b", "..x",);
			await client.globalTags.updateTag("a.b", ".hidden", { color: "#000000", },);
			await client.globalTags.deleteTag("v1.2", "x..",);
			await client.globalTags.createCategory({ name: "...", },);
			expect(seen,).toEqual([
				`GET ${TAGS}/a.b/tags/..x`,
				`PUT ${TAGS}/a.b/tags/.hidden`,
				`DELETE ${TAGS}/v1.2/tags/x..`,
				`POST ${TAGS}`,
			],);
		},);
	});
});

describe("comparison SDK identifiers", () => {
	it("rejects dot-segment comparison ids and project keys before any request", async () => {
		for (const dot of DOT_SEGMENTS) {
			await expectNoRequest((c,) => c.modelComparisons.get(dot,),);
			await expectNoRequest((c,) => c.modelComparisons.update(dot, {},),);
			await expectNoRequest((c,) => c.modelComparisons.delete(dot,),);
			await expectNoRequest((c,) => c.evaluationComparisons.get(dot,),);
			await expectNoRequest((c,) => c.evaluationComparisons.update(dot, {},),);
			await expectNoRequest((c,) => c.evaluationComparisons.delete(dot,),);
			await expectNoRequest((c,) => c.modelComparisons.list(dot,),);
			await expectNoRequest((c,) => c.evaluationComparisons.list(dot,),);
			await expectNoRequest(
				(c,) =>
					c.modelComparisons.create({
						displayName: "n",
						predictionType: "REGRESSION",
						projectKey: dot,
					},),
			);
			await expectNoRequest(
				(c,) =>
					c.evaluationComparisons.create({ displayName: "n", modelTaskType: "LLM", projectKey: dot, },),
			);
		}
	});

	it("still addresses ids that merely contain dots", async () => {
		await withSdk(async (client, seen,) => {
			await client.modelComparisons.get("v1.2",);
			await client.evaluationComparisons.delete("..x", "my.project",);
			expect(seen,).toEqual([
				"GET /public/api/projects/P/modelcomparisons/v1.2",
				"DELETE /public/api/projects/my.project/evaluationcomparisons/..x",
			],);
		},);
	});
});

describe("scenario delete SDK identifiers", () => {
	it("rejects dot-segment scenario ids before any DELETE request", async () => {
		for (const dot of DOT_SEGMENTS) {
			await expectNoRequest((client,) => client.scenarios.delete(dot,),);
		}
	});

	it("still deletes scenario ids that merely contain dots", async () => {
		await withSdk(async (client, seen,) => {
			await client.scenarios.delete("release..candidate",);
			expect(seen,).toEqual([
				"DELETE /public/api/projects/P/scenarios/release..candidate/",
			],);
		},);
	});
});

async function noRequestFailures(
	cases: string[][],
	message: RegExp = MESSAGE,
): Promise<void> {
	const requests: string[] = [];
	await withCliServer((req, res,) => {
		requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
		sendJson(res, {},);
	}, async (url,) => {
		const env = cliEnv(url,);
		let next = 0;
		await Promise.all(Array.from({ length: 6, }, async () => {
			while (next < cases.length) {
				const argv = cases[next++];
				const failure = await dssFailure(argv, { env, },);
				expect(failure.code, argv.join(" ",),).not.toBe(0,);
				expect(failure.stdout + failure.stderr, argv.join(" ",),).toMatch(message,);
			}
		},),);
	},);
	expect(requests,).toEqual([],);
}

describe("CLI identifiers", () => {
	it(
		"global-tag mutations and reads reject dot-segment names, in plans, dry-runs and applies",
		async () => {
			const cases: string[][] = [];
			for (const dot of DOT_SEGMENTS) {
				const modes = [[], ["--plan",], ["--dry-run",],];
				for (const mode of modes) {
					cases.push(
						["global-tag", "update", dot, "--data", '{"color":"x"}', ...mode,],
						["global-tag", "delete", dot, ...mode,],
						["global-tag", "create", "--data", JSON.stringify({ name: dot, },), ...mode,],
						["global-tag", "create-tag", dot, "--data", '{"name":"t"}', ...mode,],
						["global-tag", "create-tag", "d", "--data", JSON.stringify({ name: dot, },), ...mode,],
						["global-tag", "update-tag", "d", dot, "--data", '{"color":"#000000"}', ...mode,],
						["global-tag", "delete-tag", "d", dot, ...mode,],
					);
				}
				cases.push(["global-tag", "get", dot,], ["global-tag", "get-tag", "d", dot,],);
			}
			await noRequestFailures(cases,);
		},
		120_000,
	);

	it(
		"global-tag tag actions with a missing tag name fail instead of targeting the collection",
		async () => {
			await noRequestFailures([
				["global-tag", "update-tag", "d", "--data", '{"color":"#000000"}', "--plan",],
				["global-tag", "delete-tag", "d", "--plan",],
				["global-tag", "delete-tag", "d", "--dry-run",],
				["global-tag", "get-tag", "d",],
			], /tagName|Usage|usage/,);
		},
		60_000,
	);

	it(
		"comparison commands reject dot-segment ids and project keys, in plans, dry-runs and applies",
		async () => {
			const cases: string[][] = [];
			for (const resource of ["model-comparison", "evaluation-comparison",]) {
				const typeFlag = resource === "model-comparison" ? "--prediction-type" : "--model-task-type";
				for (const dot of DOT_SEGMENTS) {
					for (const mode of [[], ["--plan",], ["--dry-run",],]) {
						cases.push(
							[resource, "update", dot, "--data", "{}", "--project-key", "P", ...mode,],
							[resource, "delete", dot, "--project-key", "P", ...mode,],
							[resource, "create", "--name", "n", typeFlag, "REGRESSION", "--project-key", dot, ...mode,],
						);
					}
					cases.push([resource, "get", dot, "--project-key", "P",],);
				}
			}
			await noRequestFailures(cases,);
		},
		180_000,
	);

	it("valid dotted names plan to the exact unnormalized route", async () => {
		const env = cliEnv("http://127.0.0.1:1",);
		const plan = async (argv: string[],) =>
			JSON.parse((await dss([...argv, "--plan",], { env, },)).stdout,) as Record<string, unknown>;
		expect(
			await plan(["global-tag", "update-tag", "a.b", ".hidden", "--data", '{"color":"#000000"}',],),
		)
			.toMatchObject({ method: "PUT", endpoint: `${TAGS}/a.b/tags/.hidden`, },);
		expect(await plan(["global-tag", "delete-tag", "v1.2", "..x",],),)
			.toMatchObject({ method: "DELETE", endpoint: `${TAGS}/v1.2/tags/..x`, },);
		expect(await plan(["global-tag", "create", "--data", '{"name":"..."}',],),)
			.toMatchObject({ method: "POST", endpoint: TAGS, },);
		expect(await plan(["model-comparison", "delete", "v1.2", "--project-key", "my.project",],),)
			.toMatchObject({
				method: "DELETE",
				endpoint: "/public/api/projects/my.project/modelcomparisons/v1.2",
			},);
		expect(
			await plan(["evaluation-comparison", "update", "..x", "--data", "{}", "--project-key", "P",],),
		)
			.toMatchObject({
				method: "PUT",
				endpoint: "/public/api/projects/P/evaluationcomparisons/..x",
			},);
	}, 60_000,);
});
