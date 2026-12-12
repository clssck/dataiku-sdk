import { describe, expect, it, } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse, } from "node:http";
import { type AddressInfo, } from "node:net";
import { DataikuClient, } from "../src/client.js";
import { ClientValidationError, } from "../src/errors.js";

interface Seen {
	method: string;
	url: string;
	body: unknown;
	contentType: string | undefined;
}

async function withServer(
	respond: (seen: Seen, res: ServerResponse,) => void,
	run: (client: DataikuClient, seen: Seen[],) => Promise<void>,
): Promise<void> {
	const seen: Seen[] = [];
	const server = createServer((req: IncomingMessage, res,) => {
		let raw = "";
		req.on("data", (chunk,) => {
			raw += chunk.toString();
		},);
		req.on("end", () => {
			const entry: Seen = {
				method: req.method ?? "",
				url: req.url ?? "",
				body: raw === "" ? undefined : JSON.parse(raw,),
				contentType: req.headers["content-type"],
			};
			seen.push(entry,);
			respond(entry, res,);
		},);
	},);
	const listening = Promise.withResolvers<void>();
	server.listen(0, "127.0.0.1", () => listening.resolve(),);
	await listening.promise;
	const { port, } = server.address() as AddressInfo;
	try {
		await run(
			new DataikuClient({ url: `http://127.0.0.1:${String(port,)}`, apiKey: "test-key", },),
			seen,
		);
	} finally {
		const closed = Promise.withResolvers<void>();
		server.close(() => closed.resolve(),);
		await closed.promise;
	}
}

function json(res: ServerResponse, body: unknown,): void {
	res.statusCode = 200;
	res.setHeader("Content-Type", "application/json",);
	res.end(JSON.stringify(body,),);
}

const BASE = "/public/api/admin/global-tag-categories";
const CATEGORY = {
	name: "department",
	globalTags: [{ name: "engineering", color: "#0f6d82", },],
	appliesTo: ["PROJECT",],
};

describe("GlobalTagsResource transport", () => {
	it("lists, gets, creates and updates categories on the documented routes", async () => {
		await withServer((seen, res,) => {
			if (seen.method === "PUT") {
				res.statusCode = 200;
				res.end();
				return;
			}
			json(res, seen.url === BASE && seen.method === "GET" ? [CATEGORY,] : CATEGORY,);
		}, async (client, seen,) => {
			await expect(client.globalTags.listCategories(),).resolves.toEqual([CATEGORY,],);
			await expect(client.globalTags.getCategory("dept/ünit x",),).resolves.toEqual(CATEGORY,);
			const body = { name: "department", globalTags: [{ name: "sales", },], appliesTo: ["PROJECT",], };
			await expect(client.globalTags.createCategory(body,),).resolves.toEqual(CATEGORY,);
			await expect(
				client.globalTags.updateCategory("dept/ünit x", { name: "business-unit", },),
			).resolves.toBeUndefined();
			expect(seen.map((s,) => [s.method, s.url, s.body,],),).toEqual([
				["GET", BASE, undefined,],
				["GET", `${BASE}/dept%2F%C3%BCnit%20x`, undefined,],
				["POST", BASE, body,],
				["PUT", `${BASE}/dept%2F%C3%BCnit%20x`, { name: "business-unit", },],
			],);
			expect(seen[2].contentType,).toContain("application/json",);
		},);
	});

	it("creates, gets and updates tags below their category with encoded names", async () => {
		await withServer((seen, res,) => {
			if (seen.method === "PUT") {
				res.statusCode = 200;
				res.end();
				return;
			}
			json(res, { name: "engineering", color: "#0f6d82", },);
		}, async (client, seen,) => {
			await client.globalTags.createTag("a b", { name: "t/1", color: "#123883", },);
			await client.globalTags.getTag("a b", "t/1",);
			await client.globalTags.updateTag("a b", "t/1", { color: "#119911", },);
			expect(seen.map((s,) => [s.method, s.url, s.body,],),).toEqual([
				["POST", `${BASE}/a%20b/tags`, { name: "t/1", color: "#123883", },],
				["GET", `${BASE}/a%20b/tags/t%2F1`, undefined,],
				["PUT", `${BASE}/a%20b/tags/t%2F1`, { color: "#119911", },],
			],);
		},);
	});

	it("sends category deletes to /{categoryName} with the documented query", async () => {
		await withServer((_seen, res,) => {
			res.statusCode = 200;
			res.end();
		}, async (client, seen,) => {
			await expect(client.globalTags.deleteCategory("dept",),).resolves.toEqual({ deleted: "dept", },);
			await expect(client.globalTags.deleteCategory("dept", { deletionMode: "REMOVE", },),)
				.resolves.toEqual({ deleted: "dept", deletionMode: "REMOVE", },);
			await expect(
				client.globalTags.deleteCategory("dept", {
					deletionMode: "REASSIGN",
					reassignTo: "other cat&x",
				},),
			).resolves.toEqual({ deleted: "dept", deletionMode: "REASSIGN", reassignTo: "other cat&x", },);
			expect(seen.map((s,) => `${s.method} ${s.url}`,),).toEqual([
				`DELETE ${BASE}/dept`,
				`DELETE ${BASE}/dept?deletionMode=REMOVE`,
				`DELETE ${BASE}/dept?deletionMode=REASSIGN&reassignTo=other%20cat%26x`,
			],);
			expect(seen.every((s,) => s.body === undefined,),).toBe(true,);
		},);
	});

	it("sends tag deletes to /{categoryName}/tags/{tagName} with the documented query", async () => {
		await withServer((_seen, res,) => {
			res.statusCode = 200;
			res.end();
		}, async (client, seen,) => {
			await expect(client.globalTags.deleteTag("dept", "eng",),).resolves.toEqual({
				deleted: "eng",
				category: "dept",
			},);
			await client.globalTags.deleteTag("dept", "eng", {
				deletionMode: "REASSIGN",
				reassignTo: "sales",
			},);
			await client.globalTags.deleteTag("dept", "eng", { deletionMode: "KEEP", },);
			expect(seen.map((s,) => `${s.method} ${s.url}`,),).toEqual([
				`DELETE ${BASE}/dept/tags/eng`,
				`DELETE ${BASE}/dept/tags/eng?deletionMode=REASSIGN&reassignTo=sales`,
				`DELETE ${BASE}/dept/tags/eng?deletionMode=KEEP`,
			],);
		},);
	});

	it("surfaces DSS errors from deletes instead of reporting success", async () => {
		await withServer((_seen, res,) => {
			res.statusCode = 404;
			res.setHeader("Content-Type", "application/json",);
			res.end(JSON.stringify({ message: "Unknown category", },),);
		}, async (client,) => {
			await expect(client.globalTags.deleteCategory("nope",),).rejects.toMatchObject({
				status: 404,
			},);
		},);
	});

	it("rejects a non-array category list rather than returning an empty list", async () => {
		await withServer((_seen, res,) => json(res, { oops: true, },), async (client,) => {
			await expect(client.globalTags.listCategories(),).rejects.toThrow(/did not return an array/,);
		},);
	});
});

async function expectRejected(
	run: (client: DataikuClient,) => Promise<unknown>,
	message: RegExp,
): Promise<void> {
	await withServer((_seen, res,) => json(res, {},), async (client, seen,) => {
		const error = await run(client,).catch((e: unknown,) => e,);
		expect(error,).toBeInstanceOf(ClientValidationError,);
		expect((error as Error).message,).toMatch(message,);
		expect(seen,).toEqual([],);
	},);
}

describe("GlobalTagsResource validation (no request is sent)", () => {
	it("rejects empty or non-string identifiers", async () => {
		await expectRejected((c,) => c.globalTags.getCategory("",), /categoryName/,);
		await expectRejected((c,) => c.globalTags.getCategory("  ",), /categoryName/,);
		await expectRejected((c,) => c.globalTags.getTag("dept", "",), /tagName/,);
		await expectRejected((c,) => c.globalTags.deleteTag("", "x",), /categoryName/,);
		await expectRejected((c,) => c.globalTags.deleteCategory(undefined as never,), /categoryName/,);
	});

	it("rejects malformed bodies", async () => {
		await expectRejected((c,) => c.globalTags.createCategory({} as never,), /body\.name/,);
		await expectRejected((c,) => c.globalTags.createCategory(null as never,), /JSON object/,);
		await expectRejected(
			(c,) => c.globalTags.createCategory({ name: "x", globalTags: "a", } as never,),
			/globalTags must be an array/,
		);
		await expectRejected(
			(c,) => c.globalTags.createCategory({ name: "x", globalTags: [{ color: "#000", },], },),
			/body\.name/,
		);
		await expectRejected(
			(c,) => c.globalTags.createCategory({ name: "x", appliesTo: ["",], },),
			/appliesTo/,
		);
		await expectRejected(
			(c,) => c.globalTags.createCategory({ name: "x", appliesTo: "PROJECT", } as never,),
			/appliesTo/,
		);
		await expectRejected((c,) => c.globalTags.updateCategory("x", {},), /at least one property/,);
		await expectRejected(
			(c,) => c.globalTags.createTag("x", { color: "#000", } as never,),
			/body\.name/,
		);
		await expectRejected(
			(c,) => c.globalTags.createTag("x", { name: "t", color: 5, } as never,),
			/color/,
		);
		await expectRejected((c,) => c.globalTags.updateTag("x", "t", {},), /at least one property/,);
		await expectRejected((c,) => c.globalTags.updateTag("x", "t", { name: " ", },), /body\.name/,);
	});

	it("validates deletionMode and reassignTo for both destructive routes", async () => {
		for (
			const remove of [
				(c: DataikuClient, o: object,) => c.globalTags.deleteCategory("d", o,),
				(c: DataikuClient, o: object,) => c.globalTags.deleteTag("d", "t", o,),
			]
		) {
			await expectRejected(
				(c,) => remove(c, { deletionMode: "keep", },),
				/deletionMode must be one of/,
			);
			await expectRejected((c,) => remove(c, { deletionMode: "DROP", },), /KEEP, REMOVE, REASSIGN/,);
			await expectRejected((c,) => remove(c, { deletionMode: "REASSIGN", },), /requires reassignTo/,);
			await expectRejected(
				(c,) => remove(c, { deletionMode: "REASSIGN", reassignTo: " ", },),
				/requires reassignTo/,
			);
			await expectRejected(
				(c,) => remove(c, { deletionMode: "KEEP", reassignTo: "x", },),
				/only valid with deletionMode REASSIGN/,
			);
			await expectRejected(
				(c,) => remove(c, { deletionMode: "REMOVE", reassignTo: "", },),
				/only valid/,
			);
			await expectRejected((c,) => remove(c, { reassignTo: "x", },), /only valid/,);
		}
		await expectRejected(
			(c,) => c.globalTags.deleteCategory("d", { deletionMode: "REASSIGN", reassignTo: "d", },),
			/another category/,
		);
	});
});
