import { describe, expect, it, } from "bun:test";
import { createHash, } from "node:crypto";
import {
	cliEnv,
	dss,
	dssFailure,
	join,
	mkdirSync,
	readBody,
	rmSync,
	sendJson,
	tmpdir,
	withCliServer,
	writeFileSync,
} from "./_harness.js";

// DSS base64-decodes the `payload` field of insight create/update, per the public REST
// API and `dataiku.insights.save_data(..., encoding="base64")`. These tests assert the
// bytes the CLI sends decode back to exactly the bytes the user supplied.

type Body = Record<string, unknown>;

const sha256 = (bytes: Uint8Array,): string => createHash("sha256",).update(bytes,).digest("hex",);
const decode = (payload: unknown,): Buffer => Buffer.from(payload as string, "base64",);

// PNG signature, a NUL, 0xFF and an invalid UTF-8 continuation: none survive a text round trip.
const BINARY = Buffer.from([
	0x89,
	0x50,
	0x4e,
	0x47,
	0x0d,
	0x0a,
	0x1a,
	0x0a,
	0x00,
	0xff,
	0xfe,
	0x80,
	0xc3,
	0x28,
	0x3d,
	0x3d,
],);
const HTML = '<div style="font:14px sans-serif">Résumé ✓ a=b</div>';

const details = (id: string,) => ({
	id,
	name: "Insight",
	type: "static_file",
	projectKey: "TEST",
	params: { contentType: "text/html", filetype: "html", },
});

async function withInsightServer(
	run: (url: string, seen: { create?: Body; update?: Body; },) => Promise<void>,
): Promise<void> {
	const seen: { create?: Body; update?: Body; } = {};
	await withCliServer(async (req, res,) => {
		const { pathname, } = new URL(req.url ?? "/", "http://localhost",);
		if (req.method === "POST" && pathname === "/public/api/projects/TEST/insights/") {
			seen.create = JSON.parse(await readBody(req,),) as Body;
			sendJson(res, { id: "created-1", },);
			return;
		}
		if (req.method === "POST" && pathname === "/public/api/projects/TEST/insights/existing-1/") {
			seen.update = JSON.parse(await readBody(req,),) as Body;
			sendJson(res, { id: "existing-1", },);
			return;
		}
		const match = /^\/public\/api\/projects\/TEST\/insights\/([^/]+)\/$/.exec(pathname,);
		if (req.method === "GET" && match) {
			sendJson(res, details(match[1],),);
			return;
		}
		res.statusCode = 404;
		res.end(`unexpected ${req.method ?? ""} ${pathname}`,);
	}, (url,) => run(url, seen,),);
}

function withScratch(run: (dir: string,) => Promise<void>,): Promise<void> {
	const dir = join(tmpdir(), `dss-insight-payload-${String(process.pid,)}-${String(Date.now(),)}`,);
	mkdirSync(dir, { recursive: true, },);
	return run(dir,).finally(() => rmSync(dir, { recursive: true, force: true, },),);
}

describe("insight static-file payload encoding", () => {
	it("create --content sends the UTF-8 text base64-encoded exactly once", async () => {
		await withInsightServer(async (url, seen,) => {
			await dss([
				"insight",
				"create",
				"--name",
				"Guide",
				"--type",
				"static_file",
				"--content",
				HTML,
				"--content-type",
				"text/html",
			], { env: cliEnv(url,), },);
			expect(seen.create?.contentType,).toBe("text/html",);
			expect(seen.create?.payload,).toBe(Buffer.from(HTML, "utf-8",).toString("base64",),);
			expect(decode(seen.create?.payload,).toString("utf-8",),).toBe(HTML,);
			expect(seen.create?.insightPrototype,).toMatchObject({ name: "Guide", type: "static_file", },);
		},);
	});

	it("create --file sends binary bytes unchanged", async () => {
		await withScratch(async (dir,) => {
			const file = join(dir, "chart.png",);
			writeFileSync(file, BINARY,);
			await withInsightServer(async (url, seen,) => {
				await dss([
					"insight",
					"create",
					"--name",
					"Chart",
					"--type",
					"static_file",
					"--file",
					file,
					"--content-type",
					"image/png",
				], { env: cliEnv(url,), },);
				const bytes = decode(seen.create?.payload,);
				expect(sha256(bytes,),).toBe(sha256(BINARY,),);
				expect(seen.create?.contentType,).toBe("image/png",);
			},);
		},);
	});

	it("update --file and --content send the same encoding and keep the current insight fields", async () => {
		await withScratch(async (dir,) => {
			const file = join(dir, "chart.png",);
			writeFileSync(file, BINARY,);
			await withInsightServer(async (url, seen,) => {
				await dss([
					"insight",
					"update",
					"existing-1",
					"--file",
					file,
					"--content-type",
					"image/png",
				], { env: cliEnv(url,), },);
				expect(sha256(decode(seen.update?.payload,),),).toBe(sha256(BINARY,),);
				expect(seen.update?.contentType,).toBe("image/png",);
				expect(seen.update?.insight,).toMatchObject({ id: "existing-1", type: "static_file", },);

				await dss([
					"insight",
					"update",
					"existing-1",
					"--content",
					HTML,
					"--content-type",
					"text/html",
				], { env: cliEnv(url,), },);
				expect(decode(seen.update?.payload,).toString("utf-8",),).toBe(HTML,);
			},);
		},);
	});

	it("--data keeps the raw prototype and sends no payload", async () => {
		await withInsightServer(async (url, seen,) => {
			const prototype = {
				name: "Raw",
				type: "chart",
				params: { datasetSmartName: "orders", def: { type: "pie", }, },
			};
			await dss(["insight", "create", "--data", JSON.stringify(prototype,),], {
				env: cliEnv(url,),
			},);
			expect(seen.create?.insightPrototype,).toMatchObject(prototype,);
			expect(seen.create,).not.toHaveProperty("payload",);
		},);
	});

	it("--plan shows the exact payload the request sends", async () => {
		await withScratch(async (dir,) => {
			const file = join(dir, "chart.png",);
			writeFileSync(file, BINARY,);
			await withInsightServer(async (url, seen,) => {
				const argv = [
					"insight",
					"update",
					"existing-1",
					"--file",
					file,
					"--content-type",
					"image/png",
				];
				const plan = JSON.parse((await dss([...argv, "--plan",], { env: cliEnv(url,), },)).stdout,) as {
					payload: Body;
				};
				expect(seen.update,).toBeUndefined();
				await dss(argv, { env: cliEnv(url,), },);
				expect(plan.payload.payload,).toBe(seen.update?.payload,);
				expect(plan.payload.payload,).toBe(BINARY.toString("base64",),);
			},);
		},);
	});

	it("reports an unreadable --file as a usage error before any request", async () => {
		await withInsightServer(async (url, seen,) => {
			const failure = await dssFailure([
				"insight",
				"create",
				"--name",
				"Missing",
				"--type",
				"static_file",
				"--file",
				join(tmpdir(), "dss-insight-payload-does-not-exist.png",),
				"--content-type",
				"image/png",
			], { env: cliEnv(url,), },);
			expect(failure.code,).toBe(1,);
			expect(seen.create,).toBeUndefined();
		},);
	});
});
