import { describe, expect, it } from "bun:test";
import { DataikuError } from "../../src/errors.js";
import { cliEnv, dssFailure, sendJson, withCliServer } from "./_harness.js";

const SECRET = "PASS-s3cr3t";
const DSN = `postgresql://dbuser:${SECRET}@db.invalid/x`;

describe("DSS error text never echoes URL userinfo of any scheme", () => {
	it("scrubs a JSON error message through the formatted CLI error (500, no retries)", async () => {
		await withCliServer(
			(_req, res) => {
				sendJson(
					res,
					{
						message: `conn ${DSN} refused (retry later)`,
						errorType: "java.io.IOException",
					},
					500,
				);
			},
			async (url) => {
				const failure = await dssFailure(["admin", "get-log", "backend.log", "--retries", "0"], {
					env: cliEnv(url),
				});
				const report = JSON.parse(failure.stdout) as Record<string, unknown>;
				expect(failure.stdout + failure.stderr).not.toContain(SECRET);
				expect(failure.stdout + failure.stderr).not.toContain("dbuser");
				expect(report.error).toBe(
					"500 Internal Server Error: conn postgresql://[redacted]@db.invalid/x refused (retry later)",
				);
				expect(report).toMatchObject({ status: 500, category: "dss" });
			},
		);
	});

	it("scrubs plain-text bodies and keeps the status classification", async () => {
		await withCliServer(
			(_req, res) => {
				res.statusCode = 403;
				res.end(`denied for jdbc:${DSN}; mail ops@example.test; https://u:${SECRET}@h.invalid/p`);
			},
			async (url) => {
				const failure = await dssFailure(["admin", "list-logs"], { env: cliEnv(url) });
				const report = JSON.parse(failure.stdout) as {
					error: string;
					code: string;
					status: number;
				};
				expect(failure.stdout).not.toContain(SECRET);
				expect(report.code).toBe("permission_denied");
				expect(report.status).toBe(403);
				expect(report.error).toContain("jdbc:postgresql://[redacted]@db.invalid/x");
				expect(report.error).toContain("ops@example.test");
				expect(report.error).toContain("https://[redacted]@h.invalid/p");
			},
		);
	});
});

describe("DataikuError.message", () => {
	it("scrubs userinfo before the summary is truncated, so a cut password cannot survive", () => {
		const padding = "x".repeat(180);
		const err = new DataikuError(400, "Bad Request", `${padding} ${DSN} tail`);
		expect(err.message).not.toContain("PASS");
		expect(err.message).not.toContain("dbuser");
		expect(err.message).toContain("postgresql://[redac");
	});

	it("keeps ordinary text, e-mail addresses and already scrubbed userinfo unchanged", () => {
		const body = JSON.stringify({
			message:
				"bad value for ops@example.test at redis://[redacted]@cache.invalid:6379/0 and https://h.invalid/a@b",
		});
		const err = new DataikuError(400, "Bad Request", body);
		expect(err.message).toBe(
			"400 Bad Request: bad value for ops@example.test at redis://[redacted]@cache.invalid:6379/0 and https://h.invalid/a@b",
		);
		expect(err.category).toBe("validation");
	});
});
