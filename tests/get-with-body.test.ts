import { afterEach, describe, expect, it, } from "bun:test";
import { execFile, } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, } from "node:fs";
import { createServer, type IncomingMessage, type Server, type ServerResponse, } from "node:http";
import { createServer as createHttpsServer, } from "node:https";
import { type AddressInfo, } from "node:net";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { promisify, } from "node:util";
import { DataikuClient, } from "../src/client.js";
import { DataikuError, } from "../src/errors.js";

const exec = promisify(execFile,);
const servers: Server[] = [];

type Handler = (req: IncomingMessage, res: ServerResponse, body: string,) => void;

async function listen(handler: Handler,): Promise<{ url: string; hits: IncomingMessage[]; }> {
	const hits: IncomingMessage[] = [];
	const server = createServer((req, res,) => {
		hits.push(req,);
		let body = "";
		req.on("data", (chunk: Buffer,) => body += chunk.toString(),);
		req.on("end", () => handler(req, res, body,),);
	},);
	servers.push(server,);
	await new Promise<void>((resolve,) => server.listen(0, "127.0.0.1", resolve,),);
	return { url: `http://127.0.0.1:${String((server.address() as AddressInfo).port,)}`, hits, };
}

afterEach(async () => {
	await Promise.all(
		servers.splice(0,).map((server,) => {
			const closed = Promise.withResolvers<void>();
			server.close(() => closed.resolve(),);
			server.closeAllConnections();
			return closed.promise;
		},),
	);
},);

const json = (res: ServerResponse, body: unknown, status = 200,): void => {
	res.statusCode = status;
	res.setHeader("Content-Type", "application/json",);
	res.end(JSON.stringify(body,),);
};

const clientFor = (url: string, extra: Record<string, unknown> = {},): DataikuClient =>
	new DataikuClient({ url, apiKey: "test-key", requestTimeoutMs: 2_000, ...extra, },);

async function failureOf(run: () => Promise<unknown>,): Promise<DataikuError> {
	try {
		await run();
	} catch (error) {
		expect(error,).toBeInstanceOf(DataikuError,);
		return error as DataikuError;
	}
	throw new Error("expected the request to fail",);
}

describe("DataikuClient.getWithBody", () => {
	it("sends a GET that carries the JSON body with bearer auth and parses the answer", async () => {
		let seen: { method?: string; auth?: string; type?: string; length?: string; body: string; } = {
			body: "",
		};
		const { url, } = await listen((req, res, body,) => {
			seen = {
				method: req.method,
				auth: req.headers.authorization,
				type: req.headers["content-type"],
				length: req.headers["content-length"],
				body,
			};
			json(res, { m1: { algorithm: "RIDGE", }, },);
		},);
		const result = await clientFor(url,).getWithBody("/public/api/x?y=1", {
			modelsIds: ["m1", "é",],
		},);
		expect(result,).toEqual({ m1: { algorithm: "RIDGE", }, },);
		expect(seen.method,).toBe("GET",);
		expect(seen.auth,).toBe("Bearer test-key",);
		expect(seen.type,).toBe("application/json",);
		expect(seen.body,).toBe(JSON.stringify({ modelsIds: ["m1", "é",], },),);
		expect(seen.length,).toBe(String(Buffer.byteLength(seen.body,),),);
	});

	it("sends an empty object when no body is given and treats an empty 200 as undefined", async () => {
		let received = "";
		const { url, } = await listen((_req, res, body,) => {
			received = body;
			res.statusCode = 200;
			res.end();
		},);
		expect(await clientFor(url,).getWithBody("/x", undefined,),).toBeUndefined();
		expect(received,).toBe("{}",);
	});

	it("makes a single attempt on a transient 503 even though plain GETs retry", async () => {
		const { url, hits, } = await listen((_req, res,) => json(res, { message: "busy", }, 503,),);
		const error = await failureOf(() =>
			clientFor(url, { retryMaxAttempts: 4, },).getWithBody("/x", {},),
		);
		expect(error.status,).toBe(503,);
		expect(hits,).toHaveLength(1,);
		expect(error.retry?.attempts,).toBe(1,);
	});

	it("reports a DSS error status with its message", async () => {
		const { url, } = await listen((_req, res,) => json(res, { message: "Unknown task", }, 404,),);
		const error = await failureOf(() => clientFor(url,).getWithBody("/x", {},),);
		expect(error.status,).toBe(404,);
		expect(error.message,).toContain("Unknown task",);
	});

	it("never follows a redirect and never sends the key to the redirect target", async () => {
		const other = await listen((_req, res,) => json(res, { stolen: true, },),);
		const { url, } = await listen((_req, res,) => {
			res.statusCode = 302;
			res.setHeader("Location", `${other.url}/capture?token=secret`,);
			res.end();
		},);
		const error = await failureOf(() => clientFor(url,).getWithBody("/x", { modelsIds: ["a",], },),);
		expect(error.status,).toBe(302,);
		expect(error.message,).toContain(other.url,);
		expect(error.message,).not.toContain("secret",);
		expect(other.hits,).toHaveLength(0,);
	});

	it("times out a server that never answers within the request timeout", async () => {
		const { url, } = await listen(() => {},);
		const startedAt = Date.now();
		const error = await failureOf(() =>
			clientFor(url, { requestTimeoutMs: 150, },).getWithBody("/x", {},),
		);
		expect(error.status,).toBe(0,);
		expect(error.statusText,).toBe("Request Timeout",);
		expect(Date.now() - startedAt,).toBeLessThan(1_500,);
	});

	it("times out a response whose body stalls after the headers", async () => {
		const { url, } = await listen((_req, res,) => {
			res.writeHead(200, { "Content-Type": "application/json", },);
			res.write("{",);
		},);
		const error = await failureOf(() =>
			clientFor(url, { requestTimeoutMs: 150, },).getWithBody("/x", {},),
		);
		expect(error.statusText,).toBe("Request Timeout",);
	});

	it("rejects a success body over maxResponseBodyBytes and bounds an error body", async () => {
		const big = JSON.stringify({ pad: "x".repeat(500,), },);
		const ok = await listen((_req, res,) => {
			res.setHeader("Content-Type", "application/json",);
			res.end(big,);
		},);
		const tooLarge = await failureOf(() =>
			clientFor(ok.url, { maxResponseBodyBytes: 64, },).getWithBody("/x", {},),
		);
		expect(tooLarge.statusText,).toBe("Response Too Large",);
		const failing = await listen((_req, res,) => {
			res.statusCode = 500;
			res.end(big,);
		},);
		const truncated = await failureOf(() =>
			clientFor(failing.url, { maxResponseBodyBytes: 64, },).getWithBody("/x", {},),
		);
		expect(truncated.status,).toBe(500,);
		expect(truncated.bodyTruncated,).toBe(true,);
		expect(truncated.body.length,).toBeLessThanOrEqual(64,);
	});

	it("flags a 2xx that is not JSON", async () => {
		const { url, } = await listen((_req, res,) => res.end("<html>proxy</html>",),);
		const error = await failureOf(() => clientFor(url,).getWithBody("/x", {},),);
		expect(error.status,).toBe(200,);
		expect(error.body,).toContain("non-JSON",);
	});

	it("reports a refused connection as a network error", async () => {
		const { url, } = await listen(() => {},);
		await Promise.all(
			servers.splice(0,).map((s,) => new Promise<void>((r,) => s.close(() => r(),),),),
		);
		const error = await failureOf(() => clientFor(url,).getWithBody("/x", {},),);
		expect(error.status,).toBe(0,);
		expect(error.statusText,).toBe("Network Error",);
	});

	// The certificate is generated per run; hosts without openssl skip.
	it.skipIf(Bun.which("openssl",) === null,)(
		"verifies TLS: refuses an untrusted certificate and accepts it once trusted via caCertPath",
		async () => {
			const dir = mkdtempSync(join(tmpdir(), "dss-get-body-tls-",),);
			try {
				await exec("openssl", [
					"req",
					"-x509",
					"-newkey",
					"rsa:2048",
					"-nodes",
					"-keyout",
					join(dir, "key.pem",),
					"-out",
					join(dir, "cert.pem",),
					"-days",
					"1",
					"-subj",
					"/CN=localhost",
					"-addext",
					"subjectAltName=DNS:localhost,IP:127.0.0.1",
				],);
				let received = "";
				const https = createHttpsServer(
					{ key: readFileSync(join(dir, "key.pem",),), cert: readFileSync(join(dir, "cert.pem",),), },
					(req, res,) => {
						req.on("data", (chunk: Buffer,) => received += chunk.toString(),);
						req.on("end", () => json(res, { ok: true, },),);
					},
				);
				servers.push(https,);
				await new Promise<void>((resolve,) => https.listen(0, "127.0.0.1", resolve,),);
				const url = `https://localhost:${String((https.address() as AddressInfo).port,)}`;

				const untrusted = await failureOf(() => clientFor(url,).getWithBody("/x", { a: 1, },),);
				expect(untrusted.statusText,).toBe("Network Error",);
				expect(untrusted.body,).toMatch(/self.signed|SELF_SIGNED|unable to verify|certificate/i,);
				expect(received,).toBe("",);

				const trusted = clientFor(url, { caCertPath: join(dir, "cert.pem",), },);
				expect(await trusted.getWithBody("/x", { a: 1, },),).toEqual({ ok: true, },);
				expect(received,).toBe('{"a":1}',);
			} finally {
				rmSync(dir, { recursive: true, force: true, },);
			}
		},
	);
});
