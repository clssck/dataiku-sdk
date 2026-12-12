import { describe, expect, it, } from "bun:test";
import {
	cliEnv,
	dss,
	dssFailure,
	type IncomingMessage,
	readBody,
	sendJson,
	withCliServer,
} from "./_harness.js";

type Seen = { method: string; url: string; body: string; };

async function run(
	respond: (req: IncomingMessage,) => unknown,
	args: string[],
	check: (stdout: string, seen: Seen[],) => void,
): Promise<void> {
	const seen: Seen[] = [];
	await withCliServer(async (req, res,) => {
		seen.push({ method: req.method ?? "", url: req.url ?? "", body: await readBody(req,), },);
		sendJson(res, respond(req,),);
	}, async (url,) => {
		const { stdout, } = await dss(args, { env: cliEnv(url,), },);
		check(stdout, seen,);
	},);
}

async function failure(
	args: string[],
): Promise<{ code: number | null; stderr: string; seen: Seen[]; }> {
	const seen: Seen[] = [];
	let result: { code: number | null; stderr: string; } = { code: null, stderr: "", };
	await withCliServer(async (req, res,) => {
		seen.push({ method: req.method ?? "", url: req.url ?? "", body: await readBody(req,), },);
		sendJson(res, {},);
	}, async (url,) => {
		const failed = await dssFailure(args, { env: cliEnv(url,), },);
		result = { code: failed.code, stderr: `${failed.stderr}${failed.stdout}`, };
	},);
	return { ...result, seen, };
}

const statusByUrl = (req: IncomingMessage,) => req.url?.endsWith("/status",) ? "OK" : { NP: "OK", };

describe("data-quality current-status", () => {
	it("prints the bare DSS status; `status` keeps the per-partition summary", async () => {
		const respond = statusByUrl;
		await run(respond, ["data-quality", "current-status", "orders",], (stdout, seen,) => {
			expect(JSON.parse(stdout,),).toBe("OK",);
			expect(seen.map((s,) => s.url,),).toEqual([
				"/public/api/projects/TEST/datasets/orders/data-quality/status",
			],);
		},);
		await run(respond, ["data-quality", "status", "orders",], (stdout, seen,) => {
			expect(JSON.parse(stdout,),).toEqual({ NP: "OK", },);
			expect(seen[0].url,).toBe(
				"/public/api/projects/TEST/datasets/orders/data-quality/status-by-partition",
			);
		},);
	});

	it("requires the dataset argument before any request", async () => {
		const failed = await failure(["data-quality", "current-status",],);
		expect(failed.code,).toBe(1,);
		expect(failed.seen,).toEqual([],);
	});
});

describe("ml-task models-snippets", () => {
	const base = "/public/api/projects/TEST/models/lab/AN/TASK/models-snippets";

	it("reads every model by default and filters with --model-ids", async () => {
		const snippets = { M1: { algorithm: "GBT_REGRESSION", }, };
		await run(() => snippets, ["ml-task", "models-snippets", "AN", "TASK",], (stdout, seen,) => {
			expect(JSON.parse(stdout,),).toEqual(snippets,);
			expect(seen,).toEqual([{ method: "GET", url: base, body: "{}", },],);
		},);
		await run(
			() => snippets,
			["ml-task", "models-snippets", "AN", "TASK", "--model-ids", "M1, M2",],
			(_stdout, seen,) => {
				expect(seen,).toEqual([{ method: "GET", url: base, body: '{"modelsIds":["M1","M2"]}', },],);
			},
		);
	});

	it("rejects an empty --model-ids list and missing task ids without a request", async () => {
		const empty = await failure(["ml-task", "models-snippets", "AN", "TASK", "--model-ids", ",",],);
		expect(empty.code,).not.toBe(0,);
		expect(empty.stderr,).toContain("modelIds",);
		const missing = await failure(["ml-task", "models-snippets", "AN",],);
		expect(missing.code,).toBe(1,);
		expect(empty.seen.concat(missing.seen,),).toEqual([],);
	});
});

describe("feature-store list-feature-groups", () => {
	it("lists instance-wide without a project key", async () => {
		const groups = [{ projectKey: "P", name: "fg", },];
		await run(() => groups, ["feature-store", "list-feature-groups",], (stdout, seen,) => {
			expect(JSON.parse(stdout,),).toEqual(groups,);
			expect(seen.map((s,) => `${s.method} ${s.url}`,),).toEqual([
				"GET /public/api/feature-store/feature-groups",
			],);
		},);
	});

	it("rejects stray arguments before any request", async () => {
		const failed = await failure(["feature-store", "list-feature-groups", "extra",],);
		expect(failed.code,).toBe(1,);
		expect(failed.seen,).toEqual([],);
	});
});
