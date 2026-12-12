import { describe, expect, it, } from "bun:test";
import * as fs from "node:fs";
import type { IncomingMessage, ServerResponse, } from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { DataikuClient, } from "../../src/client.js";
import { cliEnv, dss, dssFailure, sendJson, withCliServer, } from "./_harness.js";

const BASE = "/public/api/projects/TEST/datasets";
const FIXTURES = path.join(import.meta.dir, "..", "fixtures", "import-file",);

interface Recorded {
	method: string;
	path: string;
	body: Buffer;
}

interface FakeOptions {
	/** `METHOD suffix` of the request that answers `failStatus` (suffix is relative to the datasets base). */
	failOn?: string;
	failStatus?: number;
	existing?: string[];
	/** What DSS's format detection returns for an uploaded workbook (`ok: false` to fail it). */
	detection?: Record<string, unknown>;
}

const DETECTED_COLUMNS = [{ name: "sku", type: "string", }, { name: "qty", type: "bigint", },];
const DETECTION = {
	format: {
		ok: true,
		type: "excel",
		params: { sheets: "*", parseHeaderRow: true, },
		schemaDetection: { newSchema: { columns: DETECTED_COLUMNS, }, },
	},
};

/** A stateful DSS fake for the datasets API surface that `dataset import-file` touches. */
function fakeDss(options: FakeOptions = {},) {
	const requests: Recorded[] = [];
	const datasets = new Map<string, Record<string, unknown>>();
	const files = new Map<string, Array<{ filename: string; length: number; }>>();
	const uploads = new Map<string, Buffer>();
	for (const name of options.existing ?? []) {
		datasets.set(name, { name, type: "Filesystem", params: { connection: "keep", }, },);
	}
	const handler = async (req: IncomingMessage, res: ServerResponse,) => {
		const chunks: Buffer[] = [];
		for await (const chunk of req) chunks.push(chunk as Buffer,);
		const body = Buffer.concat(chunks,);
		const url = new URL(req.url ?? "/", "http://localhost",);
		const method = req.method ?? "GET";
		requests.push({ method, path: url.pathname, body, },);
		if (url.pathname.startsWith("/public/api/futures/",) && method === "GET") {
			sendJson(res, {
				jobId: "f1",
				hasResult: true,
				alive: false,
				result: options.detection ?? DETECTION,
			},);
			return;
		}
		const suffix = url.pathname.startsWith(BASE,) ? url.pathname.slice(BASE.length,) : url.pathname;
		if (options.failOn === `${method} ${suffix}`) {
			res.statusCode = options.failStatus ?? 500;
			res.end(JSON.stringify({ message: "injected failure", },),);
			return;
		}
		const parts = suffix.split("/",).filter(Boolean,);
		const name = parts[0];
		if (parts.length === 0 && method === "GET") {
			sendJson(res, [...datasets.values(),],);
		} else if (parts.length === 0 && method === "POST") {
			const created = JSON.parse(body.toString(),) as { name: string; type: string; params: object; };
			datasets.set(created.name, {
				name: created.name,
				type: created.type,
				params: created.params,
				schema: { columns: [], },
			},);
			sendJson(res, {},);
		} else if (parts.length === 1 && method === "GET" && datasets.has(name,)) {
			sendJson(res, datasets.get(name,),);
		} else if (parts.length === 1 && method === "PUT" && datasets.has(name,)) {
			datasets.set(name, JSON.parse(body.toString(),) as Record<string, unknown>,);
			sendJson(res, {},);
		} else if (parts[1] === "schema" && method === "PUT" && datasets.has(name,)) {
			datasets.set(name, {
				...datasets.get(name,),
				schema: JSON.parse(body.toString(),) as Record<string, unknown>,
			},);
			sendJson(res, {},);
		} else if (parts[1] === "actions" && method === "POST" && datasets.has(name,)) {
			sendJson(res, { jobId: "f1", hasResult: false, alive: true, },);
		} else if (parts[1] === "uploaded" && method === "GET" && datasets.has(name,)) {
			sendJson(res, files.get(name,) ?? [],);
		} else if (parts[1] === "uploaded" && method === "POST" && datasets.has(name,)) {
			const text = body.toString("latin1",);
			const fileName = /filename="([^"]+)"/.exec(text,)?.[1] ?? "";
			const start = body.indexOf("\r\n\r\n",) + 4;
			const end = body.lastIndexOf(`\r\n--`,);
			const content = body.subarray(start, end,);
			uploads.set(name, content,);
			files.set(name, [{ filename: fileName, length: content.length, },],);
			res.statusCode = 204;
			res.end();
		} else {
			res.statusCode = 404;
			res.end("unexpected request",);
		}
	};
	return {
		handler,
		requests,
		datasets,
		uploads,
		writes: () => requests.filter((r,) => r.method !== "GET",),
	};
}

function withTempDir<T,>(run: (dir: string,) => Promise<T>,): Promise<T> {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dss-import-file-",),);
	return run(dir,).finally(() => fs.rmSync(dir, { recursive: true, force: true, },),);
}

const BOM = Buffer.from([0xEF, 0xBB, 0xBF,],);
const QUOTED_CSV = '"id","na,me","note ""q"""\r\n1,"Ann, Jr.","say ""hi"""\r\n2,Bob,\r\n';
const SCHEMA = {
	columns: [
		{ name: "id", type: "bigint", },
		{ name: "na,me", type: "string", },
		{ name: 'note "q"', type: "string", },
	],
};

function errorOf(stdout: string,) {
	return JSON.parse(stdout,) as {
		code: string;
		category: string;
		exitCode: number;
		error: string;
		hint?: string;
		details?: Record<string, unknown>;
	};
}

async function importWithFailure(failOn: string, failStatus: number,) {
	return withTempDir(async (dir,) => {
		const csvPath = path.join(dir, "d.csv",);
		fs.writeFileSync(csvPath, "id,secret_col\n1,SECRET-ROW-VALUE\n",);
		const fake = fakeDss({ failOn, failStatus, },);
		let outcome: { code: number | null; stdout: string; stderr: string; } | undefined;
		await withCliServer(fake.handler, async (url,) => {
			outcome = await dssFailure(["dataset", "import-file", "d", csvPath,], {
				env: cliEnv(url,),
			},);
		},);
		return { fake, outcome: outcome!, };
	},);
}

async function runImport(
	dir: string,
	fake: ReturnType<typeof fakeDss>,
	args: string[],
): Promise<Record<string, unknown>> {
	let result: Record<string, unknown> = {};
	await withCliServer(fake.handler, async (url,) => {
		const { stdout, } = await dss(["dataset", "import-file", ...args,], {
			env: cliEnv(url,),
			cwd: dir,
		},);
		result = JSON.parse(stdout,) as Record<string, unknown>;
	},);
	return result;
}

describe("dataset import-file", () => {
	it("creates, uploads the validated bytes, stores the schema, pins the CSV format, and verifies", async () => {
		await withTempDir(async (dir,) => {
			const csvPath = path.join(dir, "people.csv",);
			const schemaPath = path.join(dir, "people.schema.json",);
			// BOM + CRLF + quoted header cells containing a comma and quotes.
			fs.writeFileSync(csvPath, Buffer.concat([BOM, Buffer.from(QUOTED_CSV,),],),);
			fs.writeFileSync(schemaPath, JSON.stringify(SCHEMA,),);
			const fake = fakeDss({ existing: ["other",], },);
			let result: Record<string, unknown> = {};
			await withCliServer(fake.handler, async (url,) => {
				const { stdout, } = await dss([
					"dataset",
					"import-file",
					"people",
					csvPath,
					"--schema-file",
					schemaPath,
				], { env: cliEnv(url,), },);
				result = JSON.parse(stdout,) as Record<string, unknown>;
			},);
			expect(result,).toEqual({
				imported: "people",
				resource: "dataset",
				projectKey: "TEST",
				fileName: "people.csv",
				format: "csv",
				formatInferred: true,
				normalized: false,
				sourceBytes: Buffer.byteLength(QUOTED_CSV,) + 3,
				bytes: Buffer.byteLength(QUOTED_CSV,),
				rows: 2,
				columns: SCHEMA.columns,
				schemaSource: "explicit",
				bomRemoved: true,
				stages: ["validate", "check", "create", "upload", "schema", "format", "verify",],
			},);
			// The uploaded bytes are exactly the validated payload: no BOM, CRLF kept.
			expect(fake.uploads.get("people",)?.toString("utf8",),).toBe(QUOTED_CSV,);
			const stored = fake.datasets.get("people",)!;
			expect(stored,).toMatchObject({
				type: "UploadedFiles",
				formatType: "csv",
				formatParams: { separator: ",", charset: "utf8", parseHeaderRow: true, },
				schema: SCHEMA,
			},);
			// Writes happen in stage order and the pre-existing dataset is never addressed.
			expect(fake.writes().map((r,) => `${r.method} ${r.path.slice(BASE.length,)}`,),).toEqual([
				"POST /",
				"POST /people/uploaded/files",
				"PUT /people/schema",
				"PUT /people",
			],);
			expect(fake.requests.some((r,) => r.path.includes("/other",),),).toBe(false,);
		},);
	});

	it("defaults every header column to string", async () => {
		await withTempDir(async (dir,) => {
			const csvPath = path.join(dir, "d.csv",);
			fs.writeFileSync(csvPath, "id,amount\n1,2.5\n",);
			const fake = fakeDss();
			await withCliServer(fake.handler, async (url,) => {
				const { stdout, } = await dss(["dataset", "import-file", "d", csvPath,], {
					env: cliEnv(url,),
				},);
				expect(JSON.parse(stdout,),).toMatchObject({
					schemaSource: "header",
					bomRemoved: false,
					columns: [{ name: "id", type: "string", }, { name: "amount", type: "string", },],
				},);
			},);
			expect(fake.datasets.get("d",),).toMatchObject({
				schema: { columns: [{ name: "id", type: "string", }, { name: "amount", type: "string", },], },
			},);
		},);
	});

	it("refuses an existing dataset without touching it", async () => {
		await withTempDir(async (dir,) => {
			const csvPath = path.join(dir, "d.csv",);
			fs.writeFileSync(csvPath, "id\n1\n",);
			const fake = fakeDss({ existing: ["people",], },);
			const before = JSON.stringify(fake.datasets.get("people",),);
			await withCliServer(fake.handler, async (url,) => {
				const failure = await dssFailure(["dataset", "import-file", "people", csvPath,], {
					env: cliEnv(url,),
				},);
				expect(failure.code,).toBe(1,);
				const error = errorOf(failure.stdout,);
				expect(error,).toMatchObject({
					code: "validation_failed",
					details: {
						failedStage: "check",
						lastConfirmedStage: "validate",
						datasetCreated: false,
					},
				},);
			},);
			expect(fake.writes(),).toEqual([],);
			expect(fake.requests.map((r,) => r.path,),).toEqual([`${BASE}/`,],);
			expect(JSON.stringify(fake.datasets.get("people",),),).toBe(before,);
		},);
	});

	describe("local validation happens before any DSS request", () => {
		const cases: Array<
			{ label: string; csv: Buffer | string; schema?: unknown; code: string; message: RegExp; }
		> = [
			{
				label: "invalid UTF-8",
				csv: Buffer.from([0x69, 0x64, 0x0A, 0xFF, 0xFE, 0x0A,],),
				code: "validation_failed",
				message: /not valid UTF-8/,
			},
			{ label: "empty file", csv: "", code: "validation_failed", message: /empty/, },
			{
				label: "duplicate header column",
				csv: "a,b,a\n1,2,3\n",
				code: "validation_failed",
				message: /repeats column "a"/,
			},
			{
				label: "empty header column",
				csv: "a,,c\n1,2,3\n",
				code: "validation_failed",
				message: /header column 2 is empty/,
			},
			{
				label: "ragged record",
				csv: "a,b\n1,2\n3\n",
				code: "validation_failed",
				message: /line 3 has 1 field/,
			},
			{
				label: "unterminated quote",
				csv: 'a,b\n1,"2\n',
				code: "validation_failed",
				message: /unterminated quoted field starting on line 2/,
			},
			{
				label: "stray text after a closing quote",
				csv: 'a,b\n"1"x,2\n',
				code: "validation_failed",
				message: /after a closing quote/,
			},
			{
				label: "schema names not matching the header",
				csv: "a,b\n1,2\n",
				schema: { columns: [{ name: "a", type: "bigint", }, { name: "c", type: "string", },], },
				code: "validation_failed",
				message: /Schema column 2 is "c" but the CSV header has "b"/,
			},
			{
				label: "schema column count mismatch",
				csv: "a,b\n1,2\n",
				schema: { columns: [{ name: "a", type: "bigint", },], },
				code: "validation_failed",
				message: /Schema has 1 column\(s\); the CSV header has 2/,
			},
			{
				label: "unknown schema type",
				csv: "a\n1\n",
				schema: { columns: [{ name: "a", type: "integer", },], },
				code: "validation_failed",
				message: /missing or unsupported "type"/,
			},
			{
				label: "cell that is not its numeric type, without echoing the cell",
				csv: "id,n\n1,SECRET-CELL\n",
				schema: { columns: [{ name: "id", type: "bigint", }, { name: "n", type: "double", },], },
				code: "validation_failed",
				message: /line 2, column "n" \(double\)/,
			},
		];
		for (const entry of cases) {
			it(entry.label, async () => {
				await withTempDir(async (dir,) => {
					const csvPath = path.join(dir, "bad.csv",);
					fs.writeFileSync(csvPath, entry.csv,);
					const args = ["dataset", "import-file", "bad", csvPath,];
					if (entry.schema !== undefined) {
						const schemaPath = path.join(dir, "schema.json",);
						fs.writeFileSync(schemaPath, JSON.stringify(entry.schema,),);
						args.push("--schema-file", schemaPath,);
					}
					const fake = fakeDss();
					await withCliServer(fake.handler, async (url,) => {
						const failure = await dssFailure(args, { env: cliEnv(url,), },);
						expect(failure.code,).toBe(1,);
						const error = errorOf(failure.stdout,);
						expect(error.code,).toBe(entry.code,);
						expect(error.error,).toMatch(entry.message,);
						expect(error.details,).toMatchObject({
							failedStage: "validate",
							lastConfirmedStage: null,
							datasetCreated: false,
						},);
						expect(failure.stdout,).not.toContain("SECRET-CELL",);
						expect(failure.stdout,).not.toContain('"integer"',);
					},);
					expect(fake.requests,).toEqual([],);
				},);
			},);
		}

		it("missing file, unreadable schema file, and invalid dataset name", async () => {
			await withTempDir(async (dir,) => {
				const csvPath = path.join(dir, "ok.csv",);
				fs.writeFileSync(csvPath, "a\n1\n",);
				const fake = fakeDss();
				await withCliServer(fake.handler, async (url,) => {
					const env = { env: cliEnv(url,), };
					const missing = await dssFailure(
						["dataset", "import-file", "x", path.join(dir, "nope.csv",),],
						env,
					);
					expect(errorOf(missing.stdout,).error,).toMatch(/Cannot read file .*ENOENT/,);
					const noSchema = await dssFailure([
						"dataset",
						"import-file",
						"x",
						csvPath,
						"--schema-file",
						path.join(dir, "nope.json",),
					], env,);
					expect(errorOf(noSchema.stdout,).error,).toMatch(/Cannot read schema file .*ENOENT/,);
					const badName = await dssFailure(["dataset", "import-file", "bad-name", csvPath,], env,);
					expect(errorOf(badName.stdout,).error,).toMatch(/Dataset name "bad-name" is invalid/,);
				},);
				expect(fake.requests,).toEqual([],);
			},);
		});

		it("rejects a file over the size cap before reading it", async () => {
			await withTempDir(async (dir,) => {
				const csvPath = path.join(dir, "huge.csv",);
				fs.writeFileSync(csvPath, "a\n",);
				fs.truncateSync(csvPath, 64 * 1024 * 1024 + 1,);
				const fake = fakeDss();
				await withCliServer(fake.handler, async (url,) => {
					const failure = await dssFailure(["dataset", "import-file", "huge", csvPath,], {
						env: cliEnv(url,),
					},);
					expect(failure.code,).toBe(1,);
					expect(errorOf(failure.stdout,).error,).toContain("accepts at most 67108864 bytes",);
				},);
				expect(fake.requests,).toEqual([],);
			},);
		});
	});

	describe("failures after the dataset may exist", () => {
		it("reports the confirmed and failed stage when the schema write fails, and never retries or rolls back", async () => {
			const { fake, outcome, } = await importWithFailure("PUT /d/schema", 500,);
			expect(outcome.code,).toBe(2,);
			const error = errorOf(outcome.stdout,);
			expect(error,).toMatchObject({
				code: "ambiguous_outcome",
				exitCode: 2,
				details: {
					datasetName: "d",
					failedStage: "schema",
					lastConfirmedStage: "upload",
					completedStages: ["validate", "check", "create", "upload",],
					remainingStages: ["schema", "format", "verify",],
					datasetCreated: true,
				},
			},);
			const schemaHint = error.hint ?? "";
			expect(schemaHint,).toContain("do not upload again",);
			expect(schemaHint,).not.toContain("upload-file",);
			expect(outcome.stdout + outcome.stderr,).not.toContain("SECRET-ROW-VALUE",);
			expect(outcome.stdout + outcome.stderr,).not.toContain("test-key",);
			// One attempt per write, no later stage, no deletion; the dataset stays for inspection.
			expect(fake.writes().map((r,) => `${r.method} ${r.path.slice(BASE.length,)}`,),).toEqual([
				"POST /",
				"POST /d/uploaded/files",
				"PUT /d/schema",
			],);
			expect(fake.datasets.has("d",),).toBe(true,);
		});

		it("treats a definite 4xx after create the same way: dataset kept, stages reported", async () => {
			const { fake, outcome, } = await importWithFailure("PUT /d", 400,);
			expect(outcome.code,).toBe(2,);
			expect(errorOf(outcome.stdout,),).toMatchObject({
				code: "ambiguous_outcome",
				details: {
					failedStage: "format",
					lastConfirmedStage: "schema",
					datasetCreated: true,
					remainingStages: ["format", "verify",],
					formatSettings: { formatType: "csv", formatParams: { separator: ",", }, },
				},
			},);
			// The hint never tells the caller to repeat the confirmed upload or schema write.
			const hint = errorOf(outcome.stdout,).hint ?? "";
			expect(hint,).toContain("do not upload or write the schema again",);
			expect(hint,).not.toContain("upload-file",);
			// A rerun is only advised after the dataset is deleted (import-file refuses an existing name).
			expect(hint,).toContain("delete it (dss dataset delete d) and rerun import-file",);
			expect(fake.writes().filter((r,) => r.method === "DELETE",),).toEqual([],);
		});

		it("marks a 5xx on create as an unknown creation, with no retry", async () => {
			const { fake, outcome, } = await importWithFailure("POST /", 500,);
			expect(outcome.code,).toBe(2,);
			expect(errorOf(outcome.stdout,),).toMatchObject({
				code: "ambiguous_outcome",
				details: { failedStage: "create", lastConfirmedStage: "check", datasetCreated: "unknown", },
			},);
			expect(fake.writes().length,).toBe(1,);
		});

		it("keeps the DSS refusal when create is definitely rejected", async () => {
			const { fake, outcome, } = await importWithFailure("POST /", 403,);
			expect(outcome.code,).toBe(2,);
			expect(errorOf(outcome.stdout,),).toMatchObject({
				code: "permission_denied",
				details: { failedStage: "create", lastConfirmedStage: "check", datasetCreated: false, },
			},);
			expect(fake.writes().length,).toBe(1,);
		});

		it("reports a failed list as the check stage before anything is written", async () => {
			const { fake, outcome, } = await importWithFailure("GET /", 500,);
			expect(outcome.code,).toBe(3,);
			expect(errorOf(outcome.stdout,).details,).toMatchObject({
				failedStage: "check",
				lastConfirmedStage: "validate",
				datasetCreated: false,
			},);
			expect(fake.writes(),).toEqual([],);
		});
	});

	describe("plan and dry-run", () => {
		it("plans offline, and the plan matches the requests apply sends", async () => {
			await withTempDir(async (dir,) => {
				const csvPath = path.join(dir, "people.csv",);
				const schemaPath = path.join(dir, "people.schema.json",);
				fs.writeFileSync(csvPath, Buffer.concat([BOM, Buffer.from(QUOTED_CSV,),],),);
				fs.writeFileSync(schemaPath, JSON.stringify(SCHEMA,),);
				const args = [
					"dataset",
					"import-file",
					"people",
					csvPath,
					"--schema-file",
					schemaPath,
				];
				const fake = fakeDss();
				let plan: {
					exact: boolean;
					method: string;
					endpoint: string;
					payload: unknown;
					requests: Array<
						{ sequence: number; method: string; endpoint: string; payload?: unknown; }
					>;
				} | undefined;
				await withCliServer(fake.handler, async (url,) => {
					const planned = await dss([...args, "--plan",], { env: cliEnv(url,), },);
					plan = JSON.parse(planned.stdout,) as NonNullable<typeof plan>;
					expect(fake.requests,).toEqual([],);
					await dss(args, { env: cliEnv(url,), },);
				},);
				const planned = plan!;
				expect(planned.exact,).toBe(false,);
				const plannedWrites = planned.requests.filter((r,) => r.method !== "GET",);
				const sentWrites = fake.writes();
				expect(plannedWrites.map((r,) => `${r.method} ${r.endpoint}`,),).toEqual(
					sentWrites.map((r,) => `${r.method} ${r.path}`,),
				);
				// Bodies the plan states exactly: create and schema.
				expect(plannedWrites[0].payload,).toEqual(JSON.parse(sentWrites[0].body.toString(),),);
				expect(plannedWrites[2].payload,).toEqual(JSON.parse(sentWrites[2].body.toString(),),);
				expect(planned.requests[2].payload,).toMatchObject({
					fileName: "people.csv",
					bytes: fake.uploads.get("people",)!.length,
				},);
			},);
		});

		it("fails a plan on invalid local input without contacting DSS", async () => {
			await withTempDir(async (dir,) => {
				const csvPath = path.join(dir, "bad.csv",);
				fs.writeFileSync(csvPath, "a,a\n1,2\n",);
				const fake = fakeDss();
				await withCliServer(fake.handler, async (url,) => {
					const failure = await dssFailure(
						["dataset", "import-file", "bad", csvPath, "--plan",],
						{ env: cliEnv(url,), },
					);
					expect(failure.code,).toBe(1,);
					expect(errorOf(failure.stdout,).error,).toContain('repeats column "a"',);
				},);
				expect(fake.requests,).toEqual([],);
			},);
		});

		it("dry-run validates and checks the name with reads only, and refuses a taken name", async () => {
			await withTempDir(async (dir,) => {
				const csvPath = path.join(dir, "d.csv",);
				fs.writeFileSync(csvPath, "id,v\n1,a\n2,b\n",);
				const fake = fakeDss({ existing: ["taken",], },);
				await withCliServer(fake.handler, async (url,) => {
					const { stdout, } = await dss(["dataset", "import-file", "fresh", csvPath, "--dry-run",], {
						env: cliEnv(url,),
					},);
					expect(JSON.parse(stdout,),).toMatchObject({
						dryRun: true,
						action: "import-file",
						name: "fresh",
						rows: 2,
						fileName: "fresh.csv",
						columns: [{ name: "id", type: "string", }, { name: "v", type: "string", },],
					},);
					const taken = await dssFailure(["dataset", "import-file", "taken", csvPath, "--dry-run",], {
						env: cliEnv(url,),
					},);
					expect(errorOf(taken.stdout,),).toMatchObject({
						code: "validation_failed",
						details: { failedStage: "check", datasetCreated: false, },
					},);
				},);
				expect(fake.writes(),).toEqual([],);
			},);
		});
	});

	it("SDK and CLI produce the same result and the same stored dataset", async () => {
		await withTempDir(async (dir,) => {
			const csvPath = path.join(dir, "p.csv",);
			fs.writeFileSync(csvPath, Buffer.concat([BOM, Buffer.from(QUOTED_CSV,),],),);
			const fake = fakeDss();
			await withCliServer(fake.handler, async (url,) => {
				const client = new DataikuClient({ url, apiKey: "test-key", projectKey: "TEST", },);
				const sdk = await client.datasets.importFile("viasdk", csvPath, { columns: SCHEMA.columns, },);
				const schemaPath = path.join(dir, "s.json",);
				fs.writeFileSync(schemaPath, JSON.stringify(SCHEMA,),);
				const { stdout, } = await dss(
					["dataset", "import-file", "viacli", csvPath, "--schema-file", schemaPath,],
					{ env: cliEnv(url,), },
				);
				const cli = JSON.parse(stdout,) as Record<string, unknown>;
				const { imported, resource, ...cliRest } = cli;
				const { datasetName, fileName, ...sdkRest } = sdk;
				expect([imported, resource,],).toEqual(["viacli", "dataset",],);
				expect(datasetName,).toBe("viasdk",);
				expect(fileName,).toBe("viasdk.csv",);
				const { fileName: cliFileName, ...cliComparable } = cliRest;
				expect(cliFileName,).toBe("viacli.csv",);
				expect(cliComparable,).toEqual(sdkRest,);
			},);
			const { name: _a, ...sdkStored } = fake.datasets.get("viasdk",)!;
			const { name: _b, ...cliStored } = fake.datasets.get("viacli",)!;
			expect(cliStored,).toEqual(sdkStored,);
			expect(fake.uploads.get("viacli",),).toEqual(fake.uploads.get("viasdk",),);
		},);
	});

	describe("other formats", () => {
		it("uploads a TSV as is with a tab separator, inferred from .tsv", async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(dir, "t.tsv",);
				const text = 'id\tnote\n1\t"a\tb ""q"""\n';
				fs.writeFileSync(file, text,);
				const fake = fakeDss();
				const result = await runImport(dir, fake, ["tsv_ds", file,],);
				expect(result,).toMatchObject({
					format: "tsv",
					formatInferred: true,
					normalized: false,
					fileName: "tsv_ds.tsv",
					rows: 1,
				},);
				expect(fake.uploads.get("tsv_ds",)?.toString(),).toBe(text,);
				expect(fake.datasets.get("tsv_ds",),).toMatchObject({
					formatType: "csv",
					formatParams: { separator: "\t", parseHeaderRow: true, },
				},);
			},);
		});

		it("refuses an ambiguous .csv before any request and accepts --format csv-semicolon", async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(dir, "s.csv",);
				fs.writeFileSync(file, "a;b\n1;2\n",);
				const fake = fakeDss();
				await withCliServer(fake.handler, async (url,) => {
					const failure = await dssFailure(["dataset", "import-file", "semi", file,], {
						env: cliEnv(url,),
					},);
					const error = errorOf(failure.stdout,);
					expect(error.error,).toMatch(/ambiguous/,);
					expect(error.hint,).toContain("--format csv-semicolon",);
				},);
				expect(fake.requests,).toEqual([],);
				const result = await runImport(dir, fake, ["semi", file, "--format", "csv-semicolon",],);
				expect(result,).toMatchObject({ format: "csv-semicolon", formatInferred: false, rows: 1, },);
				expect(fake.datasets.get("semi",),).toMatchObject({
					formatParams: { separator: ";", },
					schema: { columns: [{ name: "a", type: "string", }, { name: "b", type: "string", },], },
				},);
			},);
		});

		it("refuses unsupported or unknown extensions without a request", async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(dir, "data.txt",);
				fs.writeFileSync(file, "a\n1\n",);
				const fake = fakeDss();
				await withCliServer(fake.handler, async (url,) => {
					const failure = await dssFailure(["dataset", "import-file", "x", file,], {
						env: cliEnv(url,),
					},);
					expect(errorOf(failure.stdout,).error,).toContain('extension ".txt"',);
					const bad = await dssFailure(["dataset", "import-file", "x", file, "--format", "yaml",], {
						env: cliEnv(url,),
					},);
					expect(errorOf(bad.stdout,).error,).toContain('Unsupported import format "yaml"',);
				},);
				expect(fake.requests,).toEqual([],);
			},);
		});

		it("normalizes JSON Lines with nested and missing keys to a canonical CSV with JSON cells", async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(dir, "events.ndjson",);
				fs.writeFileSync(
					file,
					'{"id":1,"tags":["a","b"],"meta":{"k":1.0},"note":"x,y"}\n{"id":2,"note":"q\\"z"}\n',
				);
				const fake = fakeDss();
				const result = await runImport(dir, fake, ["ev", file, "--format", "ndjson",],);
				expect(result,).toMatchObject({
					format: "jsonl",
					normalized: true,
					fileName: "ev.csv",
					rows: 2,
					schemaSource: "inferred",
					columns: [
						{ name: "id", type: "bigint", },
						{ name: "tags", type: "array", },
						{ name: "meta", type: "object", },
						{ name: "note", type: "string", },
					],
				},);
				expect(fake.uploads.get("ev",)?.toString(),).toBe(
					'id,tags,meta,note\n1,"[""a"",""b""]","{""k"":1.0}","x,y"\n2,,,"q""z"\n',
				);
				expect(fake.datasets.get("ev",),).toMatchObject({
					formatType: "csv",
					formatParams: { separator: ",", arrayMapFormat: "json", parseHeaderRow: true, },
				},);
				expect(result.bytes,).not.toBe(result.sourceBytes,);
			},);
		});

		it("imports the Parquet fixture decoded to typed columns and plans the same writes", async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(FIXTURES, "purchase_events.parquet",);
				const fake = fakeDss();
				let plan:
					| { requests: Array<{ method: string; endpoint: string; }>; reason: string; }
					| undefined;
				await withCliServer(fake.handler, async (url,) => {
					const planned = await dss(["dataset", "import-file", "pq", file, "--plan",], {
						env: cliEnv(url,),
					},);
					plan = JSON.parse(planned.stdout,) as NonNullable<typeof plan>;
					expect(fake.requests,).toEqual([],);
				},);
				expect(plan!.reason,).toContain("metadata",);
				const result = await runImport(dir, fake, ["pq", file,],);
				expect(result,).toMatchObject({
					format: "parquet",
					normalized: true,
					rows: 8,
					fileName: "pq.csv",
				},);
				const types = Object.fromEntries(
					(result.columns as Array<{ name: string; type: string; }>).map((c,) => [c.name, c.type,],),
				);
				expect(types,).toMatchObject({
					event_time: "datetimenotz",
					line_items: "array",
					quantity: "bigint",
				},);
				expect(fake.uploads.get("pq",)?.toString().split("\n",)[1],).toContain(
					"2026-11-02 14:03:11.000",
				);
				const plannedWrites = plan!.requests.filter((r,) => r.method !== "GET",);
				expect(plannedWrites.map((r,) => `${r.method} ${r.endpoint}`,),).toEqual(
					fake.writes().map((r,) => `${r.method} ${r.path}`,),
				);
			},);
		});

		it("uploads an XLSX as is, lets DSS detect format and schema, and refuses --schema-file", async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(FIXTURES, "purchase_events.xlsx",);
				const fake = fakeDss();
				const result = await runImport(dir, fake, ["xl", file,],);
				expect(result,).toMatchObject({
					format: "xlsx",
					normalized: false,
					fileName: "xl.xlsx",
					rows: null,
					schemaSource: "detected",
					columns: DETECTED_COLUMNS,
					stages: ["validate", "check", "create", "upload", "detect", "schema", "format", "verify",],
				},);
				expect(fake.uploads.get("xl",),).toEqual(fs.readFileSync(file,),);
				expect(fake.writes().map((r,) => `${r.method} ${r.path.slice(BASE.length,)}`,),).toEqual([
					"POST /",
					"POST /xl/uploaded/files",
					"POST /xl/actions/testAndDetectSettings/fsLike",
					"PUT /xl/schema",
					"PUT /xl",
				],);
				expect(JSON.parse(fake.requests.find((r,) => r.path.endsWith("fsLike",),)!.body.toString(),),)
					.toEqual({ detectPossibleFormats: true, inferStorageTypes: true, },);
				expect(fake.datasets.get("xl",),).toMatchObject({
					formatType: "excel",
					schema: { columns: DETECTED_COLUMNS, },
				},);
				const schemaPath = path.join(dir, "s.json",);
				fs.writeFileSync(schemaPath, JSON.stringify(SCHEMA,),);
				const refused = fakeDss();
				await withCliServer(refused.handler, async (url,) => {
					const failure = await dssFailure(
						["dataset", "import-file", "xl2", file, "--schema-file", schemaPath,],
						{ env: cliEnv(url,), },
					);
					expect(errorOf(failure.stdout,).error,).toContain("does not apply to xlsx",);
				},);
				expect(refused.requests,).toEqual([],);
			},);
		});

		it("stops at detect without writing a schema when DSS cannot detect the workbook", async () => {
			{
				const file = path.join(FIXTURES, "purchase_events.xlsx",);
				const fake = fakeDss({ detection: { format: { ok: false, }, }, },);
				await withCliServer(fake.handler, async (url,) => {
					const failure = await dssFailure(["dataset", "import-file", "xl", file,], {
						env: cliEnv(url,),
					},);
					const error = errorOf(failure.stdout,);
					expect(error,).toMatchObject({
						code: "ambiguous_outcome",
						details: {
							failedStage: "detect",
							lastConfirmedStage: "upload",
							datasetCreated: true,
							remainingStages: ["detect", "schema", "format", "verify",],
						},
					},);
					expect(error.hint,).toContain("do not upload again",);
				},);
				expect(fake.writes().map((r,) => r.path.slice(BASE.length,),),).toEqual([
					"/",
					"/xl/uploaded/files",
					"/xl/actions/testAndDetectSettings/fsLike",
				],);
			}
		});
		it("dry-run decodes the whole file and reports the canonical upload without writing", async () => {
			{
				const fake = fakeDss();
				await withCliServer(fake.handler, async (url,) => {
					const { stdout, } = await dss([
						"dataset",
						"import-file",
						"fresh",
						path.join(FIXTURES, "purchase_events.parquet",),
						"--dry-run",
					], { env: cliEnv(url,), },);
					expect(JSON.parse(stdout,),).toMatchObject({
						dryRun: true,
						action: "import-file",
						format: "parquet",
						normalized: true,
						rows: 8,
					},);
				},);
				expect(fake.writes(),).toEqual([],);
			}
		});
	});
});
