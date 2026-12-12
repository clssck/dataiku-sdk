import { describe, expect, it, } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, } from "node:fs";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { buildCommandRegistry, } from "../../src/cli/contract.js";
import {
	cliEnv,
	dss,
	dssFailure,
	dssWithInput,
	type IncomingMessage,
	readBody,
	sendJson,
	type ServerResponse,
	withCliServer,
} from "./_harness.js";

type Seen = { method: string; path: string; body: string; };

const LDAP_PASSWORD = "Ld4pBindPassw0rd";
const API_TOKEN = "tok-abcdef-123456";
const VAR_SECRET = "var-secret-value-777";
const LICENSE_SIGNATURE = "LICENSE-SIGNATURE-0123456789";
const LICENSE = { licensee: { company: "ACME Corporation", }, signature: LICENSE_SIGNATURE, };

const storedSettings = {
	ldapSettings: { enabled: true, host: "ldap.example.com", bindPassword: LDAP_PASSWORD, },
	mailSettings: { host: "smtp.example.com", apiToken: API_TOKEN, },
	maxThreads: 4,
};

function mock(
	seen: Seen[],
	respond: (req: IncomingMessage, res: ServerResponse, seen: Seen[],) => void,
): (req: IncomingMessage, res: ServerResponse,) => Promise<void> {
	return async (req, res,) => {
		seen.push({ method: req.method ?? "", path: req.url ?? "", body: await readBody(req,), },);
		respond(req, res, seen,);
	};
}

async function forbiddenLicenseFailure(): Promise<{ code?: string; status?: number; }> {
	let parsed: { code?: string; status?: number; } = {};
	await withCliServer(
		(_req, res,) => {
			res.statusCode = 403;
			res.end("zq9x not allowed",);
		},
		async (url,) => {
			const failure = await dssFailure(
				["admin", "set-license", "--data", '{"tier":"zq9x"}',],
				{ env: cliEnv(url,), },
			);
			parsed = JSON.parse((failure.stdout || failure.stderr).trim().split("\n",)[0],);
		},
	);
	return parsed;
}

function noneOf(output: string, secrets: string[],): void {
	for (const secret of secrets) expect(output,).not.toContain(secret,);
}

const ALL_SECRETS = [LDAP_PASSWORD, API_TOKEN, VAR_SECRET, LICENSE_SIGNATURE, "ACME Corporation",];

describe("admin reads", () => {
	it("redacts credential-like settings and variables but keeps the rest", async () => {
		const seen: Seen[] = [];
		await withCliServer(
			mock(seen, (req, res,) => {
				if (req.url?.includes("general-settings",)) sendJson(res, storedSettings,);
				else sendJson(res, { env: "prod", db_password: VAR_SECRET, },);
			},),
			async (url,) => {
				const env = cliEnv(url,);
				const settings = (await dss(["admin", "get-general-settings",], { env, },)).stdout;
				noneOf(settings, ALL_SECRETS,);
				expect(JSON.parse(settings,),).toEqual({
					ldapSettings: { enabled: true, host: "ldap.example.com", bindPassword: "[redacted]", },
					mailSettings: { host: "smtp.example.com", apiToken: "[redacted]", },
					maxThreads: 4,
				},);
				const variables = (await dss(["admin", "get-variables",], { env, },)).stdout;
				noneOf(variables, ALL_SECRETS,);
				expect(JSON.parse(variables,),).toEqual({ env: "prod", db_password: "[redacted]", },);
			},
		);
		expect(seen.map((s,) => `${s.method} ${s.path}`,),).toEqual([
			"GET /public/api/admin/general-settings",
			"GET /public/api/admin/variables/",
		],);
	});

	it("reads logs as JSON or text with a line cap and redacted credentials", async () => {
		const seen: Seen[] = [];
		const lines = ["one", 'cfg {"password":"hunter2"}', "three",];
		await withCliServer(
			mock(seen, (req, res,) => {
				if (req.url === "/public/api/admin/logs/") {
					sendJson(res, { logs: [{ name: "backend.log", totalSize: 9, lastModified: 1, },], },);
				} else {
					sendJson(res, {
						name: "backend.log",
						totalSize: 9,
						lastModified: 1,
						tail: { totalLines: 3, lines, },
						linesShown: 3,
						truncated: false,
					},);
				}
			},),
			async (url,) => {
				const env = cliEnv(url,);
				expect(JSON.parse((await dss(["admin", "list-logs",], { env, },)).stdout,),).toEqual([
					{ name: "backend.log", totalSize: 9, lastModified: 1, },
				],);
				const json = (await dss(["admin", "get-log", "backend.log",], { env, },)).stdout;
				noneOf(json, ["hunter2",],);
				expect(JSON.parse(json,).tail.lines,).toEqual([
					"one",
					'cfg {"password":"[redacted]"}',
					"three",
				],);
				const text = JSON.parse(
					(await dss(["admin", "get-log", "backend.log", "--format", "text", "--max-lines", "2",], {
						env,
					},))
						.stdout,
				);
				expect(text,).toEqual({
					name: "backend.log",
					totalSize: 9,
					lastModified: 1,
					linesShown: 2,
					truncated: true,
					text: 'cfg {"password":"[redacted]"}\nthree',
				},);
				const capped = JSON.parse(
					(await dss(["admin", "get-log", "backend.log", "--max-lines", "1",], { env, },)).stdout,
				);
				expect(capped.tail.lines,).toEqual(["three",],);
				expect(capped.linesShown,).toBe(1,);
			},
		);
		expect(seen.map((s,) => s.path,),).toEqual([
			"/public/api/admin/logs/",
			"/public/api/admin/logs/backend.log",
			"/public/api/admin/logs/backend.log",
			"/public/api/admin/logs/backend.log",
		],);
	});

	it("rejects bad log arguments before any request", async () => {
		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => sendJson(res, {},),), async (url,) => {
			const env = cliEnv(url,);
			for (
				const args of [
					["admin", "get-log",],
					["admin", "get-log", " ",],
					["admin", "get-log", "..",],
					["admin", "get-log", "a.log", "--format", "xml",],
					["admin", "get-log", "a.log", "--max-lines", "-1",],
					["admin", "get-log", "a.log", "--max-lines", "2.5",],
				]
			) {
				expect((await dssFailure(args, { env, },)).code, args.join(" ",),).toBe(1,);
			}
		},);
		expect(seen,).toEqual([],);
	});

	it("returns Prometheus metrics as a text string with the exact query, and JSON for the other metrics reads", async () => {
		const seen: Seen[] = [];
		const text = "# TYPE dku_up gauge\ndku_up 1\n";
		await withCliServer(
			mock(seen, (req, res,) => {
				if (req.url?.startsWith("/public/api/metrics-prometheus",)) {
					res.setHeader("Content-Type", "text/plain",);
					res.end(text,);
				} else if (req.url?.includes("internal-metrics",)) sendJson(res, { counters: {}, },);
				else if (req.url?.includes("licensing",)) sendJson(res, { base: { hasLicense: true, }, },);
				else sendJson(res, { counters: [{ id: "q", accruedCost: 1, },], },);
			},),
			async (url,) => {
				const env = cliEnv(url,);
				expect(JSON.parse((await dss(["admin", "get-prometheus-metrics",], { env, },)).stdout,),).toBe(
					text,
				);
				expect(
					JSON.parse(
						(await dss([
							"admin",
							"get-prometheus-metrics",
							"--name",
							"dku.*",
							"--verbosity",
							"minimal",
						], { env, },)).stdout,
					),
				).toBe(text,);
				expect(JSON.parse((await dss(["admin", "get-internal-metrics",], { env, },)).stdout,),).toEqual(
					{
						counters: {},
					},
				);
				expect(JSON.parse((await dss(["admin", "get-license-status",], { env, },)).stdout,),).toEqual({
					base: { hasLicense: true, },
				},);
				expect(JSON.parse((await dss(["admin", "get-llm-cost-counters",], { env, },)).stdout,),)
					.toEqual({
						counters: [{ id: "q", accruedCost: 1, },],
					},);
				expect(
					(await dssFailure(["admin", "get-prometheus-metrics", "--verbosity", "loud",], { env, },))
						.code,
				)
					.toBe(1,);
			},
		);
		expect(seen.map((s,) => s.path,),).toEqual([
			"/public/api/metrics-prometheus",
			"/public/api/metrics-prometheus?name=dku.*&verbosity=MINIMAL",
			"/public/api/internal-metrics",
			"/public/api/admin/licensing/status",
			"/public/api/admin/llm-cost-limiting/counters",
		],);
	});
});

describe("admin URL userinfo redaction", () => {
	const urlLines = [
		"pg postgresql://app:pgPASS1@db.example.com:5432/app",
		"jdbc jdbc:postgresql://app:jdbcPASS2@db.example.com/app?ssl=true",
		"my mysql://root:myPASS3@10.0.0.5/db",
		"redis redis://:redisPASS4@cache:6379/0",
		"ftp ftp://bob:ftpPASS5@files.example.com/x",
		"git ssh://git:sshPASS6@host/repo.git",
		"web https://u:httpPASS7@h.example.com/p",
	];
	const keepLines = [
		"mail admin@example.com sent",
		"path https://host.example.com/users/a@b/profile",
		"query postgresql://db.example.com/app?owner=a@b",
		"mailto:ops@example.com",
		"plain line",
	];
	const passwords = [
		"pgPASS1",
		"jdbcPASS2",
		"myPASS3",
		"redisPASS4",
		"ftpPASS5",
		"sshPASS6",
		"httpPASS7",
	];

	it("redacts userinfo of any URL scheme in log lines in every output form, keeping unrelated text", async () => {
		const dir = mkdtempSync(join(tmpdir(), "admin-log-",),);
		try {
			await withCliServer((_req, res,) =>
				sendJson(res, {
					name: "backend.log",
					tail: { totalLines: 12, lines: [...urlLines, ...keepLines,], },
					truncated: false,
				},), async (url,) => {
				const env = cliEnv(url,);
				const json = (await dss(["admin", "get-log", "backend.log",], { env, },)).stdout;
				noneOf(json, passwords,);
				const lines = JSON.parse(json,).tail.lines as string[];
				expect(lines.slice(0, 7,),).toEqual([
					"pg postgresql://[redacted]@db.example.com:5432/app",
					"jdbc jdbc:postgresql://[redacted]@db.example.com/app?ssl=true",
					"my mysql://[redacted]@10.0.0.5/db",
					"redis redis://[redacted]@cache:6379/0",
					"ftp ftp://[redacted]@files.example.com/x",
					"git ssh://[redacted]@host/repo.git",
					"web https://[redacted]@h.example.com/p",
				],);
				expect(lines.slice(7,),).toEqual(keepLines,);

				const text = (await dss(["admin", "get-log", "backend.log", "--format", "text",], { env, },))
					.stdout;
				noneOf(text, passwords,);
				expect(JSON.parse(text,).text,).toContain("redis://[redacted]@cache:6379/0",);
				expect(JSON.parse(text,).text,).toContain(keepLines.join("\n",),);

				const projected =
					(await dss(["admin", "get-log", "backend.log", "--format", "text", "--fields", "text",], {
						env,
					},)).stdout;
				noneOf(projected, passwords,);
				expect(projected,).toContain("jdbc:postgresql://[redacted]@db.example.com",);

				const file = join(dir, "log.json",);
				await dss(["admin", "get-log", "backend.log", "--output", file,], { env, },);
				const written = readFileSync(file, "utf-8",);
				noneOf(written, passwords,);
				expect(written,).toContain("postgresql://[redacted]@db.example.com:5432/app",);
			},);
		} finally {
			rmSync(dir, { recursive: true, force: true, },);
		}
	});

	it("redacts URL userinfo of any scheme in settings and variables reads", async () => {
		await withCliServer((req, res,) => {
			if (req.url?.includes("general-settings",)) {
				sendJson(res, {
					db: { jdbcUrl: "jdbc:postgresql://app:pgPASS1@db/app", note: "ops@example.com", },
				},);
			} else sendJson(res, { cache: "redis://:redisPASS4@cache:6379/0", },);
		}, async (url,) => {
			const env = cliEnv(url,);
			const settings = (await dss(["admin", "get-general-settings",], { env, },)).stdout;
			noneOf(settings, ["pgPASS1",],);
			expect(JSON.parse(settings,),).toEqual({
				db: { jdbcUrl: "jdbc:postgresql://[redacted]@db/app", note: "ops@example.com", },
			},);
			const variables = (await dss(["admin", "get-variables",], { env, },)).stdout;
			noneOf(variables, ["redisPASS4",],);
			expect(JSON.parse(variables,),).toEqual({ cache: "redis://[redacted]@cache:6379/0", },);
		},);
	});
});

describe("admin get-log credential redaction", () => {
	const OWN_KEY = "OWNKEY-9f8e7d6c5b4a";
	const lines = [
		`standalone ${OWN_KEY} in text`,
		`call apiKey=${OWN_KEY} done`,
		"login password=PlainPw1 ok",
		'cfg password="Quoted Pw2" next',
		"cfg secret='Single Pw3'",
		"hdr Authorization: Bearer BearerTok4abcdef",
		"url ?token=QueryTok5&page=2",
		'json {"apiKey":"JsonKey6","tokens_total":5}',
		"tokenCount=7 passwordType=SALTED passwordless login",
		"ordinary line with key=value and user=bob",
	];
	const secrets = [
		OWN_KEY,
		"PlainPw1",
		"Quoted Pw2",
		"Single Pw3",
		"BearerTok4abcdef",
		"QueryTok5",
		"JsonKey6",
		"EnvelopeKey7",
		"EnvelopePw8",
	];

	it("redacts own key, credential assignments, and envelope credential keys in every output form", async () => {
		const dir = mkdtempSync(join(tmpdir(), "admin-log-cred-",),);
		try {
			await withCliServer((_req, res,) =>
				sendJson(res, {
					name: "backend.log",
					apiKey: "EnvelopeKey7",
					meta: { dbPassword: "EnvelopePw8", size: 4, },
					tail: { totalLines: 10, lines, },
					truncated: false,
				},), async (url,) => {
				const env = { ...cliEnv(url,), DATAIKU_API_KEY: OWN_KEY, };
				const json = (await dss(["admin", "get-log", "backend.log",], { env, },)).stdout;
				noneOf(json, secrets,);
				const parsed = JSON.parse(json,);
				expect(parsed.apiKey,).toBe("[redacted]",);
				expect(parsed.meta,).toEqual({ dbPassword: "[redacted]", size: 4, },);
				expect(parsed.tail.lines,).toEqual([
					"standalone [redacted] in text",
					"call apiKey=[redacted] done",
					"login password=[redacted] ok",
					'cfg password="[redacted]" next',
					"cfg secret='[redacted]'",
					"hdr Authorization: [redacted]",
					"url ?token=[redacted]&page=2",
					'json {"apiKey":"[redacted]","tokens_total":5}',
					"tokenCount=7 passwordType=SALTED passwordless login",
					"ordinary line with key=value and user=bob",
				],);

				const text = (await dss(["admin", "get-log", "backend.log", "--format", "text",], { env, },))
					.stdout;
				noneOf(text, secrets,);
				expect(JSON.parse(text,).text,).toBe(parsed.tail.lines.join("\n",),);

				const fields =
					(await dss(["admin", "get-log", "backend.log", "--fields", "tail.lines",], { env, },))
						.stdout;
				noneOf(fields, secrets,);

				const file = join(dir, "log.json",);
				await dss(["admin", "get-log", "backend.log", "--output", file,], { env, },);
				noneOf(readFileSync(file, "utf-8",), secrets,);
			},);
		} finally {
			rmSync(dir, { recursive: true, force: true, },);
		}
	});

	it("also scrubs the own key from other admin reads", async () => {
		await withCliServer(
			(_req, res,) => sendJson(res, { note: `via ${OWN_KEY}`, count: 2, },),
			async (url,) => {
				const env = { ...cliEnv(url,), DATAIKU_API_KEY: OWN_KEY, };
				const out = (await dss(["admin", "get-variables",], { env, },)).stdout;
				noneOf(out, [OWN_KEY,],);
				expect(JSON.parse(out,),).toEqual({ note: "via [redacted]", count: 2, },);
			},
		);
	});
});

describe("admin diagnostic reads", () => {
	const prometheus = [
		"# HELP dku_up jdbc:mysql://a:HELPPW@h/up",
		"# TYPE dku_up gauge",
		"dku_up 1",
		'dku_token_total{kind="access"} 12 1700000000',
		'dku_conn{host="h",password="LABELPW",url="postgresql://u:URLPW@h/db",apiToken=""} 1',
		'dku_secret_gauge{name="x"} 3.5e+02',
		"",
	].join("\n",);

	it("redacts credential strings and URL userinfo in JSON metrics and counters, keeping numbers", async () => {
		await withCliServer((req, res,) => {
			if (req.url?.includes("internal-metrics",)) {
				sendJson(res, {
					counters: {
						"metric.fake": {
							secretGauge: "FAKE_METRIC_VALUE_22c9",
							plainCounter: 7,
							tokenCount: 3,
							endpoint: "redis://u:METRICPW@h/0",
						},
					},
					gauges: { "db.password": { value: "GAUGEPW", count: 2, }, },
					version: "3.0.0",
				},);
			} else {
				sendJson(res, {
					counters: [{
						id: "q1",
						name: "Custom quota",
						apiKey: "FAKE_KEY_ZZ",
						accruedCost: 1.5,
						allowedQueries: 4,
					},],
				},);
			}
		}, async (url,) => {
			const env = cliEnv(url,);
			const metrics = (await dss(["admin", "get-internal-metrics",], { env, },)).stdout;
			noneOf(metrics, ["FAKE_METRIC_VALUE_22c9", "METRICPW", "GAUGEPW",],);
			expect(JSON.parse(metrics,),).toEqual({
				counters: {
					"metric.fake": {
						secretGauge: "[redacted]",
						plainCounter: 7,
						tokenCount: 3,
						endpoint: "redis://[redacted]@h/0",
					},
				},
				gauges: { "db.password": { value: "[redacted]", count: 2, }, },
				version: "3.0.0",
			},);
			const counters = (await dss(["admin", "get-llm-cost-counters",], { env, },)).stdout;
			noneOf(counters, ["FAKE_KEY_ZZ",],);
			expect(JSON.parse(counters,),).toEqual({
				counters: [{
					id: "q1",
					name: "Custom quota",
					apiKey: "[redacted]",
					accruedCost: 1.5,
					allowedQueries: 4,
				},],
			},);
		},);
	});

	it("redacts credential-named labels and URL userinfo in Prometheus text, keeping series and samples", async () => {
		await withCliServer((_req, res,) => {
			res.setHeader("Content-Type", "text/plain",);
			res.end(prometheus,);
		}, async (url,) => {
			const out = JSON.parse(
				(await dss(["admin", "get-prometheus-metrics",], { env: cliEnv(url,), },)).stdout,
			) as string;
			noneOf(out, ["HELPPW", "LABELPW", "URLPW",],);
			expect(out,).toBe([
				"# HELP dku_up jdbc:mysql://[redacted]@h/up",
				"# TYPE dku_up gauge",
				"dku_up 1",
				'dku_token_total{kind="access"} 12 1700000000',
				'dku_conn{host="h",password="[redacted]",url="postgresql://[redacted]@h/db",apiToken=""} 1',
				'dku_secret_gauge{name="x"} 3.5e+02',
				"",
			].join("\n",),);
		},);
	});
});

describe("admin save-general-settings", () => {
	it("merges into the stored settings, PUTs the whole object, and reports paths only", async () => {
		const seen: Seen[] = [];
		await withCliServer(
			mock(seen, (req, res,) => {
				if (req.method === "GET") sendJson(res, storedSettings,);
				else res.end();
			},),
			async (url,) => {
				const env = cliEnv(url,);
				const out = (await dss([
					"admin",
					"save-general-settings",
					"--data",
					JSON.stringify({ ldapSettings: { enabled: false, }, maxThreads: 8, },),
				], { env, },)).stdout;
				noneOf(out, ALL_SECRETS,);
				expect(JSON.parse(out,),).toEqual({
					updated: "general-settings",
					changed: ["ldapSettings.enabled", "maxThreads",],
				},);
			},
		);
		expect(seen.map((s,) => `${s.method} ${s.path}`,),).toEqual([
			"GET /public/api/admin/general-settings",
			"PUT /public/api/admin/general-settings",
		],);
		expect(JSON.parse(seen[1].body,),).toEqual({
			ldapSettings: { enabled: false, host: "ldap.example.com", bindPassword: LDAP_PASSWORD, },
			mailSettings: { host: "smtp.example.com", apiToken: API_TOKEN, },
			maxThreads: 8,
		},);
	});

	it("sends no PUT for a no-op or a dry run, and lists changed paths without values", async () => {
		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => sendJson(res, storedSettings,),), async (url,) => {
			const env = cliEnv(url,);
			const noop = JSON.parse(
				(await dss(["admin", "save-general-settings", "--data", '{"maxThreads":4}',], { env, },))
					.stdout,
			);
			expect(noop,).toEqual({ unchanged: true, changed: [], },);
			const dry = (await dss([
				"admin",
				"save-general-settings",
				"--data",
				`{"mailSettings":{"apiToken":"new-${API_TOKEN}"}}`,
				"--dry-run",
			], { env, },)).stdout;
			noneOf(dry, ALL_SECRETS,);
			expect(JSON.parse(dry,),).toMatchObject({
				dryRun: true,
				method: "PUT",
				endpoint: "/public/api/admin/general-settings",
				changed: ["mailSettings.apiToken",],
			},);
		},);
		expect(seen.map((s,) => s.method,),).toEqual(["GET", "GET",],);
	});

	it("rejects the redacted placeholder and an empty patch before any request", async () => {
		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => sendJson(res, storedSettings,),), async (url,) => {
			const env = cliEnv(url,);
			const placeholder = await dssFailure(
				["admin", "save-general-settings", "--data", '{"ldapSettings":{"bindPassword":"[redacted]"}}',],
				{ env, },
			);
			expect(placeholder.code,).toBe(1,);
			expect(placeholder.stdout + placeholder.stderr,).toContain("[redacted]",);
			expect((await dssFailure(["admin", "save-general-settings", "--data", "{}",], { env, },)).code,)
				.toBe(
					1,
				);
			expect((await dssFailure(["admin", "save-general-settings", "--data", "[1]",], { env, },)).code,)
				.toBe(
					1,
				);
			expect((await dssFailure(["admin", "save-general-settings",], { env, },)).code,).toBe(1,);
		},);
		expect(seen,).toEqual([],);
	});

	it("scrubs credentials the DSS error echoes back", async () => {
		await withCliServer((req, res,) => {
			if (req.method === "GET") {
				sendJson(res, storedSettings,);
				return;
			}
			res.statusCode = 400;
			res.end(`invalid settings: bindPassword=${LDAP_PASSWORD} token ${API_TOKEN}`,);
		}, async (url,) => {
			const failure = await dssFailure([
				"admin",
				"save-general-settings",
				"--data",
				'{"maxThreads":9}',
			], { env: cliEnv(url,), },);
			expect(failure.code,).not.toBe(0,);
			noneOf(failure.stdout + failure.stderr, [LDAP_PASSWORD, API_TOKEN,],);
		},);
	});
});

describe("admin save-variables", () => {
	const current = { env: "prod", old_flag: "x", api_key: VAR_SECRET, };

	async function run(
		args: string[],
		serverCurrent: Record<string, unknown> = current,
	): Promise<{ out: string; seen: Seen[]; }> {
		const seen: Seen[] = [];
		let out = "";
		await withCliServer(
			mock(seen, (req, res,) => {
				if (req.method === "GET") sendJson(res, serverCurrent,);
				else {
					res.statusCode = 204;
					res.end();
				}
			},),
			async (url,) => {
				out = (await dss(["admin", "save-variables", ...args,], { env: cliEnv(url,), },)).stdout;
			},
		);
		return { out, seen, };
	}

	it("merges, keeping omitted variables, and reports names only", async () => {
		const { out, seen, } = await run(["--data", `{"env":"dev","new_var":"v"}`,],);
		expect(seen.map((s,) => `${s.method} ${s.path}`,),).toEqual([
			"GET /public/api/admin/variables/",
			"PUT /public/api/admin/variables/",
		],);
		expect(JSON.parse(seen[1].body,),).toEqual({
			env: "dev",
			old_flag: "x",
			api_key: VAR_SECRET,
			new_var: "v",
		},);
		expect(JSON.parse(out,),).toEqual({
			updated: "variables",
			mode: "merge",
			added: ["new_var",],
			changed: ["env",],
			removed: [],
		},);
		noneOf(out, [VAR_SECRET,],);
	});

	it("unsets names, and replaces the whole set only with --replace", async () => {
		const unset = await run(["--data", "{}", "--unset", "old_flag",],);
		expect(JSON.parse(unset.seen[1].body,),).toEqual({ env: "prod", api_key: VAR_SECRET, },);
		expect(JSON.parse(unset.out,).removed,).toEqual(["old_flag",],);
		const replace = await run(["--data", '{"only":"1"}', "--replace",],);
		expect(JSON.parse(replace.seen[1].body,),).toEqual({ only: "1", },);
		expect(JSON.parse(replace.out,),).toMatchObject({
			mode: "replace",
			added: ["only",],
			removed: ["env", "old_flag", "api_key",],
		},);
		noneOf(replace.out, [VAR_SECRET,],);
	});

	it("sends no PUT for a no-op or dry run", async () => {
		const noop = await run(["--data", '{"env":"prod"}',],);
		expect(noop.seen.map((s,) => s.method,),).toEqual(["GET",],);
		expect(JSON.parse(noop.out,).unchanged,).toBe(true,);
		const dry = await run(["--data", '{"env":"dev"}', "--dry-run",],);
		expect(dry.seen.map((s,) => s.method,),).toEqual(["GET",],);
		expect(JSON.parse(dry.out,),).toMatchObject({ dryRun: true, changed: ["env",], },);
	});

	it("sends a PUT when unsetting variables named like Object.prototype members", async () => {
		const { out, seen, } = await run(
			["--data", "{}", "--unset", "constructor,toString",],
			JSON.parse('{"env":"prod","constructor":"c","toString":"t"}',),
		);
		expect(seen.map((s,) => s.method,),).toEqual(["GET", "PUT",],);
		expect(JSON.parse(seen[1].body,),).toEqual({ env: "prod", },);
		expect(JSON.parse(out,),).toMatchObject({
			removed: ["constructor", "toString",],
			added: [],
			changed: [],
		},);
	});

	it("classifies prototype-named variables as added or changed by own keys", async () => {
		const added = await run(["--data", '{"constructor":"c","toString":"t"}',],);
		expect(added.seen.map((s,) => s.method,),).toEqual(["GET", "PUT",],);
		expect(JSON.parse(added.out,),).toMatchObject({
			added: ["constructor", "toString",],
			changed: [],
		},);
		const changed = await run(
			["--data", '{"constructor":"new"}',],
			JSON.parse('{"constructor":"old"}',),
		);
		expect(JSON.parse(changed.out,),).toMatchObject({
			added: [],
			changed: ["constructor",],
			removed: [],
		},);
	});

	it("rejects invalid combinations before any request", async () => {
		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => sendJson(res, current,),), async (url,) => {
			const env = cliEnv(url,);
			for (
				const args of [
					["admin", "save-variables", "--data", "{}",],
					["admin", "save-variables", "--data", "{}", "--replace", "--unset", "a",],
					["admin", "save-variables", "--data", '{"a":"[redacted]"}',],
					["admin", "save-variables", "--data", "{}", "--unset", " , ",],
					["admin", "save-variables", "--data", "[]",],
				]
			) {
				expect((await dssFailure(args, { env, },)).code, args.join(" ",),).toBe(1,);
			}
		},);
		expect(seen,).toEqual([],);
	});
});

describe("admin set-license and add-audit-event", () => {
	it("POSTs the license file content and never echoes it", async () => {
		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => res.end("ok",),), async (url,) => {
			const env = cliEnv(url,);
			const out =
				(await dssWithInput(["admin", "set-license", "--stdin",], JSON.stringify(LICENSE,), { env, },))
					.stdout;
			noneOf(out, ALL_SECRETS,);
			expect(JSON.parse(out,),).toEqual({ updated: "license", },);
			const dry =
				(await dss(["admin", "set-license", "--data", JSON.stringify(LICENSE,), "--dry-run",], {
					env,
				},))
					.stdout;
			noneOf(dry, ALL_SECRETS,);
			expect(JSON.parse(dry,),).toMatchObject({
				dryRun: true,
				method: "POST",
				endpoint: "/public/api/admin/licensing/license",
			},);
		},);
		expect(seen.length,).toBe(1,);
		expect(seen[0].method + seen[0].path,).toBe("POST/public/api/admin/licensing/license",);
		expect(JSON.parse(seen[0].body,),).toEqual(LICENSE,);
	});

	it("keeps DSS status semantics but suppresses response detail on license failures and parse errors", async () => {
		// Short, low-entropy license components: no length threshold may be relied on.
		const shortLicense = { tier: "zq9x", seats: 7, extra: null, sig: "Wv3", };
		const markers = ["zq9x", "Wv3", "bad license",];
		for (const status of [400, 403, 500, 503,]) {
			await withCliServer(
				(req, res,) => {
					void readBody(req,).then((body,) => {
						res.statusCode = status;
						res.setHeader("Content-Type", "application/json",);
						res.end(JSON.stringify({ message: `bad license ${body} tier zq9x sig Wv3`, },),);
					},);
				},
				async (url,) => {
					const failure = await dssFailure(
						["admin", "set-license", "--data", JSON.stringify(shortLicense,),],
						{ env: cliEnv(url,), },
					);
					const output = failure.stdout + failure.stderr;
					expect(failure.code, String(status,),).not.toBe(0,);
					noneOf(output, markers,);
					expect(output, `status ${status}`,).toContain(String(status,),);
				},
			);
		}
		const forbidden = await forbiddenLicenseFailure();
		expect(forbidden,).toMatchObject({ code: "permission_denied", status: 403, },);

		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => res.end("ok",),), async (url,) => {
			const env = cliEnv(url,);
			const malformed = await dssFailure(
				["admin", "set-license", "--data", '{"sig":"Wv3","tier" zq9x}',],
				{ env, },
			);
			expect(malformed.code,).toBe(1,);
			noneOf(malformed.stdout + malformed.stderr, ["Wv3", "zq9x",],);
			const notObject = await dssFailure(["admin", "set-license", "--data", "[1]",], { env, },);
			expect(notObject.code,).toBe(1,);
			expect((await dssFailure(["admin", "set-license",], { env, },)).code,).toBe(1,);
			const planned = await dssFailure(
				["admin", "set-license", "--data", '{"sig":"Wv3","tier" zq9x}', "--plan",],
				{ env, },
			);
			noneOf(planned.stdout + planned.stderr, ["Wv3", "zq9x",],);
		},);
		expect(seen,).toEqual([],);
	});

	it("POSTs an audit entry and rejects a bad type locally", async () => {
		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => res.end("ok",),), async (url,) => {
			const env = cliEnv(url,);
			expect(
				JSON.parse(
					(await dss(["admin", "add-audit-event", "release approved", "--data", '{"ticket":"OPS-1"}',], {
						env,
					},)).stdout,
				),
			).toEqual({ logged: "release approved", },);
			for (const type of ["", "..",]) {
				expect((await dssFailure(["admin", "add-audit-event", type, "--data", "{}",], { env, },)).code,)
					.toBe(
						1,
					);
			}
			expect((await dssFailure(["admin", "add-audit-event", "t",], { env, },)).code,).toBe(1,);
		},);
		expect(seen,).toEqual([{
			method: "POST",
			path: "/public/api/admin/audit/custom/release%20approved",
			body: '{"ticket":"OPS-1"}',
		},],);
	});
});

describe("admin --plan", () => {
	it("prints redacted plans without contacting DSS", async () => {
		const seen: Seen[] = [];
		await withCliServer(mock(seen, (_req, res,) => sendJson(res, {},),), async (url,) => {
			const env = cliEnv(url,);
			const plan = async (args: string[],) =>
				(await dss(["admin", ...args, "--plan",], { env, },)).stdout;

			const license = await plan(["set-license", "--data", JSON.stringify(LICENSE,),],);
			noneOf(license, ALL_SECRETS,);
			expect(JSON.parse(license,),).toMatchObject({
				plan: true,
				method: "POST",
				endpoint: "/public/api/admin/licensing/license",
				payload: "<omitted; license content is sensitive>",
			},);

			const settings = await plan([
				"save-general-settings",
				"--data",
				JSON.stringify({ ldapSettings: { bindPassword: LDAP_PASSWORD, host: "h", }, },),
			],);
			noneOf(settings, ALL_SECRETS,);
			expect(JSON.parse(settings,),).toMatchObject({
				plan: true,
				exact: false,
				endpoint: "/public/api/admin/general-settings",
				payload: { ldapSettings: { bindPassword: "[redacted]", host: "[redacted]", }, },
			},);

			const variables = await plan([
				"save-variables",
				"--data",
				`{"k":"${VAR_SECRET}"}`,
				"--replace",
			],);
			noneOf(variables, ALL_SECRETS,);
			expect(JSON.parse(variables,),).toMatchObject({
				method: "PUT",
				endpoint: "/public/api/admin/variables/",
				payload: { k: "[redacted]", },
			},);

			const audit = await plan(["add-audit-event", "my/type", "--data", `{"token":"${API_TOKEN}"}`,],);
			noneOf(audit, ALL_SECRETS,);
			expect(JSON.parse(audit,),).toMatchObject({
				method: "POST",
				endpoint: "/public/api/admin/audit/custom/my%2Ftype",
				customMsgType: "my/type",
				payload: { token: "[redacted]", },
			},);

			const bad = await dssFailure(["admin", "save-variables", "--data", "{}", "--plan",], { env, },);
			expect(bad.code,).toBe(1,);
		},);
		expect(seen,).toEqual([],);
	});
});

describe("admin command contract", () => {
	const registry = buildCommandRegistry();
	const admin = registry["admin"] ?? {};

	it("classifies reads and writes and advertises shapes", () => {
		for (
			const action of [
				"get-general-settings",
				"list-logs",
				"get-log",
				"get-variables",
				"get-license-status",
				"get-internal-metrics",
				"get-prometheus-metrics",
				"get-llm-cost-counters",
			]
		) {
			expect(admin[action]?.sideEffect, action,).toBe("read",);
			expect(admin[action]?.requiresProject, action,).toBe(false,);
		}
		for (
			const action of ["save-general-settings", "save-variables", "set-license", "add-audit-event",]
		) {
			expect(admin[action]?.sideEffect, action,).toBe("write",);
			expect(admin[action]?.mutatesDss, action,).toBe(true,);
		}
		expect(admin["get-prometheus-metrics"]?.outputShape,).toBe("string",);
		expect(admin["list-logs"]?.outputShape,).toBe("array",);
		expect(admin["get-log"]?.outputShape,).toBe("object",);
		expect(admin["set-license"]?.destructive,).toBe("destructive",);
		expect(admin["add-audit-event"]?.idempotency,).toBe("none",);
	});
});
