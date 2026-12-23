import { describe, expect, it } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { type AddressInfo } from "node:net";
import { DataikuClient } from "../src/client.js";
import { AdminResource } from "../src/index.js";

type Seen = { method: string; url: string; body: string; contentType: string | undefined };

async function readBody(req: IncomingMessage): Promise<string> {
	let body = "";
	for await (const chunk of req) body += chunk.toString();
	return body;
}

function sendJson(res: ServerResponse, body: unknown): void {
	res.setHeader("Content-Type", "application/json");
	res.end(JSON.stringify(body));
}

async function withAdmin(
	respond: (req: IncomingMessage, res: ServerResponse) => void,
	run: (admin: AdminResource, seen: Seen[]) => Promise<void>,
): Promise<void> {
	const seen: Seen[] = [];
	const server = createServer((req, res) => {
		void readBody(req).then((body) => {
			seen.push({
				method: req.method ?? "",
				url: req.url ?? "",
				body,
				contentType: req.headers["content-type"],
			});
			respond(req, res);
		});
	});
	const listening = Promise.withResolvers<void>();
	server.listen(0, "127.0.0.1", () => listening.resolve());
	await listening.promise;
	const { port } = server.address() as AddressInfo;
	try {
		const client = new DataikuClient({ url: `http://127.0.0.1:${port}`, apiKey: "test-key" });
		await run(client.admin, seen);
	} finally {
		const closed = Promise.withResolvers<void>();
		server.close(() => closed.resolve());
		await closed.promise;
	}
}

describe("AdminResource transport", () => {
	it("reads general settings and rejects a non-object answer", async () => {
		await withAdmin(
			(_req, res) => sendJson(res, { ldapSettings: { enabled: false } }),
			async (admin, seen) => {
				expect(await admin.getGeneralSettings()).toEqual({ ldapSettings: { enabled: false } });
				expect(seen.map((s) => `${s.method} ${s.url}`)).toEqual([
					"GET /public/api/admin/general-settings",
				]);
			},
		);
		await withAdmin(
			(_req, res) => sendJson(res, []),
			async (admin) => {
				await expect(admin.getGeneralSettings()).rejects.toThrow("Unexpected DSS response");
			},
		);
	});

	it("PUTs the settings object as JSON and refuses non-objects without a request", async () => {
		await withAdmin(
			(_req, res) => res.end(),
			async (admin, seen) => {
				await admin.saveGeneralSettings({ hiveSettings: { x: 1 } });
				expect(seen).toEqual([
					{
						method: "PUT",
						url: "/public/api/admin/general-settings",
						body: JSON.stringify({ hiveSettings: { x: 1 } }),
						contentType: "application/json",
					},
				]);
				for (const bad of [null, [], "text", 3]) {
					await expect(admin.saveGeneralSettings(bad as never)).rejects.toThrow("JSON object");
				}
				expect(seen).toHaveLength(1);
			},
		);
	});

	it("lists platform logs from the {logs} envelope and rejects other shapes", async () => {
		const logs = [{ name: "backend.log", totalSize: 10, lastModified: 1 }];
		await withAdmin(
			(_req, res) => sendJson(res, { logs }),
			async (admin, seen) => {
				expect(await admin.listLogs()).toEqual(logs);
				expect(seen[0].url).toBe("/public/api/admin/logs/");
			},
		);
		await withAdmin(
			(_req, res) => sendJson(res, { other: 1 }),
			async (admin) => {
				await expect(admin.listLogs()).rejects.toThrow("logs array");
			},
		);
	});

	it("reads one log with an encoded name and redacts credentials in its lines", async () => {
		const envelope = {
			name: "backend.log",
			tail: {
				totalLines: 3,
				lines: [
					'cfg {"password":"hunter2","host":"db"}',
					"clone https://bob:s3cr3t@git.example.com/repo.git",
					"plain line",
				],
			},
			truncated: false,
		};
		await withAdmin(
			(_req, res) => sendJson(res, envelope),
			async (admin, seen) => {
				const log = await admin.getLog("dir/back end.log");
				expect(seen[0].url).toBe("/public/api/admin/logs/dir%2Fback%20end.log");
				expect(log.tail?.lines).toEqual([
					'cfg {"password":"[redacted]","host":"db"}',
					"clone https://[redacted]@git.example.com/repo.git",
					"plain line",
				]);
				expect(JSON.stringify(log)).not.toContain("hunter2");
				expect(JSON.stringify(log)).not.toContain("s3cr3t");
				for (const bad of ["", "  ", ".", ".."]) {
					await expect(admin.getLog(bad)).rejects.toThrow("log name");
				}
				expect(seen).toHaveLength(1);
			},
		);
	});

	it("POSTs a custom audit entry to the encoded type with the params as JSON", async () => {
		await withAdmin(
			(_req, res) => res.end("ok"),
			async (admin, seen) => {
				await admin.logCustomAuditEvent("my type/1", { ticket: "OPS-1" });
				await admin.logCustomAuditEvent("empty");
				expect(seen).toEqual([
					{
						method: "POST",
						url: "/public/api/admin/audit/custom/my%20type%2F1",
						body: '{"ticket":"OPS-1"}',
						contentType: "application/json",
					},
					{
						method: "POST",
						url: "/public/api/admin/audit/custom/empty",
						body: "{}",
						contentType: "application/json",
					},
				]);
				await expect(admin.logCustomAuditEvent("", {})).rejects.toThrow("customMsgType");
				await expect(admin.logCustomAuditEvent("t", [] as never)).rejects.toThrow("JSON object");
				expect(seen).toHaveLength(2);
			},
		);
	});

	it("reads and replaces global variables", async () => {
		await withAdmin(
			(req, res) => {
				if (req.method === "GET") sendJson(res, { env: "prod" });
				else {
					res.statusCode = 204;
					res.end();
				}
			},
			async (admin, seen) => {
				expect(await admin.getGlobalVariables()).toEqual({ env: "prod" });
				await admin.saveGlobalVariables({ env: "dev" });
				expect(seen.map((s) => `${s.method} ${s.url} ${s.body}`)).toEqual([
					"GET /public/api/admin/variables/ ",
					'PUT /public/api/admin/variables/ {"env":"dev"}',
				]);
				await expect(admin.saveGlobalVariables(null as never)).rejects.toThrow("JSON object");
			},
		);
	});

	it("reads license status and installs a license from text or object without echoing it on bad input", async () => {
		const license = { licensee: { company: "ACME" }, signature: "SIGNATURE-VALUE-123" };
		await withAdmin(
			(req, res) => {
				if (req.method === "GET") sendJson(res, { base: { hasLicense: true } });
				else res.end("ok");
			},
			async (admin, seen) => {
				expect(await admin.getLicenseStatus()).toEqual({ base: { hasLicense: true } });
				await admin.setLicense(JSON.stringify(license));
				await admin.setLicense(license);
				await admin.setLicense(`\uFEFF${JSON.stringify(license)}`);
				expect(seen.slice(1).map((s) => `${s.method} ${s.url} ${s.body} ${s.contentType}`)).toEqual(
					Array.from(
						{ length: 3 },
						() =>
							`POST /public/api/admin/licensing/license ${JSON.stringify(license)} application/json`,
					),
				);
				expect(seen[0].url).toBe("/public/api/admin/licensing/status");
				let message = "";
				try {
					await admin.setLicense('{"signature":"SIGNATURE-VALUE-123"');
				} catch (error) {
					message = (error as Error).message;
				}
				expect(message).toContain("did not parse as JSON");
				expect(message).not.toContain("SIGNATURE");
				await expect(admin.setLicense("[1]")).rejects.toThrow("JSON object");
				await expect(admin.setLicense("null")).rejects.toThrow("JSON object");
				expect(seen).toHaveLength(4);
			},
		);
	});

	it("reads internal metrics as JSON and Prometheus metrics as text with exact query", async () => {
		const prometheus = "# TYPE dku_up gauge\ndku_up 1\n";
		await withAdmin(
			(req, res) => {
				if (req.url?.startsWith("/public/api/internal-metrics")) {
					sendJson(res, { counters: {}, version: "3.0.0" });
				} else {
					res.setHeader("Content-Type", "text/plain");
					res.end(prometheus);
				}
			},
			async (admin, seen) => {
				expect(await admin.getInternalMetrics()).toEqual({ counters: {}, version: "3.0.0" });
				expect(await admin.getPrometheusMetrics()).toBe(prometheus);
				expect(await admin.getPrometheusMetrics({ name: "dku.*|x y", verbosity: "MINIMAL" })).toBe(
					prometheus,
				);
				expect(seen.map((s) => s.url)).toEqual([
					"/public/api/internal-metrics",
					"/public/api/metrics-prometheus",
					"/public/api/metrics-prometheus?name=dku.*%7Cx+y&verbosity=MINIMAL",
				]);
				await expect(admin.getPrometheusMetrics({ verbosity: "LOUD" as never })).rejects.toThrow(
					"verbosity",
				);
				await expect(admin.getPrometheusMetrics({ name: " " })).rejects.toThrow("name");
				expect(seen).toHaveLength(3);
			},
		);
	});

	it("reads LLM cost counters and rejects an answer without a counters array", async () => {
		const counters = {
			counters: [{ id: "q1", accruedCost: 1.5, allowedQueries: 3, blockedQueries: 0 }],
		};
		await withAdmin(
			(_req, res) => sendJson(res, counters),
			async (admin, seen) => {
				expect(await admin.getLlmCostLimitingCounters()).toEqual(counters);
				expect(seen[0].url).toBe("/public/api/admin/llm-cost-limiting/counters");
			},
		);
		await withAdmin(
			(_req, res) => sendJson(res, { counters: "x" }),
			async (admin) => {
				await expect(admin.getLlmCostLimitingCounters()).rejects.toThrow("counters array");
			},
		);
	});
});
