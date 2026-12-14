import { describe, expect, it, } from "bun:test";
import * as fs from "node:fs";
import type { IncomingMessage, ServerResponse, } from "node:http";
import * as os from "node:os";
import * as path from "node:path";
import { cliEnv, dss, dssFailure, sendJson, withCliServer, } from "./_harness.js";

const BASE = "/public/api/projects/TEST/datasets";
const FIXTURES = path.join(import.meta.dir, "..", "fixtures", "import-file",);

interface Recorded {
	method: string;
	path: string;
	body: Buffer;
}

interface Detected {
	ok: boolean;
	type?: string;
	params?: Record<string, unknown>;
	columns?: Array<{ name: string; type: string; }>;
	errorMessage?: string;
}

interface FakeOptions {
	/** What DSS answers to `detectPossibleFormats: true` (it picks the format). */
	auto: Detected;
	/** Columns DSS detects under a stored format (`detectPossibleFormats: false`). */
	storedColumns?: Array<{ name: string; type: string; }>;
	/** Data rows the data endpoint streams back. */
	rows?: number;
	existing?: string[];
}

/** Format types this fake DSS stores parameters for; others lose `formatParams`, as DSS does. */
const KNOWN = new Set(["csv", "fixed", "excel", "json", "xml", "avro",],);

/**
 * A stateful DSS fake for a native import: datasets, uploaded files, format
 * detection (a future whose result depends on the request and the stored
 * format), and the data stream the read-back counts.
 */
function fakeDss(options: FakeOptions,) {
	const requests: Recorded[] = [];
	const datasets = new Map<string, Record<string, unknown>>();
	const uploads = new Map<string, { fileName: string; content: Buffer; }>();
	const detectBodies: Array<Record<string, unknown>> = [];
	let pending: Record<string, unknown> = {};
	for (const name of options.existing ?? []) datasets.set(name, { name, type: "Filesystem", },);
	const store = (name: string, value: Record<string, unknown>,) => {
		const next = { ...value, };
		if (typeof next["formatType"] === "string" && !KNOWN.has(next["formatType"],)) {
			delete next["formatParams"];
		}
		datasets.set(name, next,);
	};
	const handler = async (req: IncomingMessage, res: ServerResponse,) => {
		const chunks: Buffer[] = [];
		for await (const chunk of req) chunks.push(chunk as Buffer,);
		const body = Buffer.concat(chunks,);
		const url = new URL(req.url ?? "/", "http://localhost",);
		const method = req.method ?? "GET";
		requests.push({ method, path: url.pathname, body, },);
		if (url.pathname.startsWith("/public/api/futures/",) && method === "GET") {
			sendJson(res, { jobId: "f1", hasResult: true, alive: false, result: pending, },);
			return;
		}
		const suffix = url.pathname.startsWith(BASE,) ? url.pathname.slice(BASE.length,) : url.pathname;
		const parts = suffix.split("/",).filter(Boolean,);
		const name = parts[0];
		const dataset = datasets.get(name,);
		if (parts.length === 0 && method === "GET") {
			sendJson(res, [...datasets.values(),],);
		} else if (parts.length === 0 && method === "POST") {
			const created = JSON.parse(body.toString(),) as { name: string; type: string; };
			datasets.set(created.name, { ...created, schema: { columns: [], }, },);
			sendJson(res, {},);
		} else if (parts.length === 1 && method === "GET" && dataset) {
			sendJson(res, dataset,);
		} else if (parts.length === 1 && method === "PUT" && dataset) {
			store(name, JSON.parse(body.toString(),) as Record<string, unknown>,);
			sendJson(res, {},);
		} else if (parts[1] === "schema" && method === "PUT" && dataset) {
			datasets.set(name, { ...dataset, schema: JSON.parse(body.toString(),), },);
			sendJson(res, {},);
		} else if (parts[1] === "actions" && method === "POST" && dataset) {
			const request = JSON.parse(body.toString(),) as Record<string, unknown>;
			detectBodies.push(request,);
			const detected: Detected = request["detectPossibleFormats"] === true
				? options.auto
				: {
					ok: true,
					type: dataset["formatType"] as string,
					params: { ...(dataset["formatParams"] as Record<string, unknown>), filledByDss: true, },
					columns: options.storedColumns ?? options.auto.columns,
				};
			pending = {
				format: {
					ok: detected.ok,
					type: detected.type,
					params: detected.params,
					...(detected.errorMessage ? { errorMessage: detected.errorMessage, } : {}),
					schemaDetection: { newSchema: { columns: detected.columns ?? [], }, },
				},
			};
			sendJson(res, { jobId: "f1", hasResult: false, alive: true, },);
		} else if (parts[1] === "uploaded" && method === "GET" && dataset) {
			const file = uploads.get(name,);
			sendJson(res, file ? [{ filename: file.fileName, length: file.content.length, },] : [],);
		} else if (parts[1] === "uploaded" && method === "POST" && dataset) {
			const text = body.toString("latin1",);
			const fileName = /filename="([^"]+)"/.exec(text,)?.[1] ?? "";
			const start = body.indexOf("\r\n\r\n",) + 4;
			const end = body.lastIndexOf(`\r\n--`,);
			uploads.set(name, { fileName, content: body.subarray(start, end,), },);
			res.statusCode = 204;
			res.end();
		} else if (parts[1] === "data" && method === "GET" && dataset) {
			const columns = (dataset["schema"] as { columns: Array<{ name: string; }>; }).columns;
			const lines = [columns.map((c,) => c.name,).join("\t",),];
			for (let row = 0; row < (options.rows ?? 3); row++) {
				lines.push(columns.map((_, index,) => `${row}-${index}`,).join("\t",),);
			}
			res.setHeader("Content-Type", "text/tab-separated-values",);
			res.end(`${lines.join("\n",)}\n`,);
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
		detectBodies,
		writes: () => requests.filter((r,) => r.method !== "GET",),
	};
}

function withTempDir<T,>(run: (dir: string,) => Promise<T>,): Promise<T> {
	const dir = fs.mkdtempSync(path.join(os.tmpdir(), "dss-import-native-",),);
	return run(dir,).finally(() => fs.rmSync(dir, { recursive: true, force: true, },),);
}

function errorOf(stdout: string,) {
	return JSON.parse(stdout,) as {
		code: string;
		error: string;
		hint?: string;
		details?: Record<string, unknown>;
	};
}

const AVRO_COLUMNS = [{ name: "id", type: "bigint", }, { name: "name", type: "string", },];
const AVRO = { ok: true, type: "avro", params: { compress: "", }, columns: AVRO_COLUMNS, };
const EXCEL = {
	ok: true,
	type: "excel",
	params: {
		maxColumns: 100000,
		parseHeaderRow: true,
		sheetSelectionMode: "NAMES",
		sheets: "*First",
	},
	columns: [{ name: "a", type: "string", },],
};
const CSV = {
	ok: true,
	type: "csv",
	params: { separator: " ", parseHeaderRow: true, },
	columns: [{ name: "col_0", type: "string", },],
};

async function runImport(fake: ReturnType<typeof fakeDss>, args: string[],) {
	let out: { result: Record<string, unknown>; stderr: string; } | undefined;
	await withCliServer(fake.handler, async (url,) => {
		const { stdout, stderr, } = await dss(["dataset", "import-file", ...args,], {
			env: cliEnv(url,),
		},);
		out = { result: JSON.parse(stdout,) as Record<string, unknown>, stderr, };
	},);
	return out!;
}

async function fail(fake: ReturnType<typeof fakeDss>, args: string[],) {
	let out: { code: number | null; stdout: string; } | undefined;
	await withCliServer(fake.handler, async (url,) => {
		out = await dssFailure(["dataset", "import-file", ...args,], { env: cliEnv(url,), },);
	},);
	return out!;
}

describe("dataset import-file native", () => {
	it(
		"imports a file with a non-canonical extension natively: original bytes, DSS format, rows read back",
		async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(dir, "events.avro",);
				const bytes = Buffer.from([0x4f, 0x62, 0x6a, 0x01, 0x00, 0xff, 0x10, 0x0a,],);
				fs.writeFileSync(file, bytes,);
				const fake = fakeDss({ auto: AVRO, rows: 5, },);
				const { result, } = await runImport(fake, ["ev", file,],);
				expect(result,).toEqual({
					imported: "ev",
					resource: "dataset",
					projectKey: "TEST",
					mode: "native",
					fileName: "events.avro",
					bytes: bytes.length,
					formatType: "avro",
					formatParams: { compress: "", },
					formatSource: "detected",
					rows: 5,
					rowsExact: true,
					columns: AVRO_COLUMNS,
					schemaSource: "detected",
					stages: ["validate", "check", "create", "upload", "detect", "schema", "format", "verify",],
				},);
				expect(fake.uploads.get("ev",),).toEqual({ fileName: "events.avro", content: bytes, },);
				expect(fake.detectBodies,).toEqual([{
					detectPossibleFormats: true,
					inferStorageTypes: true,
				},],);
				expect(fake.datasets.get("ev",),).toMatchObject({
					type: "UploadedFiles",
					formatType: "avro",
					formatParams: { compress: "", },
					schema: { columns: AVRO_COLUMNS, },
				},);
				expect(fake.writes().map((r,) => `${r.method} ${r.path.slice(BASE.length,)}`,),).toEqual([
					"POST /",
					"POST /ev/uploaded/files",
					"POST /ev/actions/testAndDetectSettings/fsLike",
					"PUT /ev/schema",
					"PUT /ev",
				],);
				// The row count comes from streaming the data back (the harness answers finish-streaming).
				expect(fake.requests.some((r,) => r.path === `${BASE}/ev/data/`,),).toBe(true,);
			},);
		},
		20_000,
	);

	it("--native uploads a canonical-extension file unchanged instead of decoding it", async () => {
		await withTempDir(async (dir,) => {
			const file = path.join(dir, "arr.json",);
			const text = '[{"id":1},{"id":2}]';
			fs.writeFileSync(file, text,);
			const fake = fakeDss({
				auto: { ok: true, type: "json", params: {}, columns: [{ name: "id", type: "string", },], },
				rows: 2,
			},);
			const { result, } = await runImport(fake, ["arr", file, "--native",],);
			expect(result,).toMatchObject({
				mode: "native",
				formatType: "json",
				fileName: "arr.json",
				rows: 2,
			},);
			expect(fake.uploads.get("arr",)?.content.toString(),).toBe(text,);
		},);
	}, 20_000,);

	it(
		"--sheet merges the sheet selector over DSS's detected Excel parameters and re-detects under it",
		async () => {
			await withTempDir(async () => {
				const file = path.join(FIXTURES, "purchase_events.xlsx",);
				const second = [{ name: "x", type: "bigint", }, { name: "y", type: "string", },];
				const fake = fakeDss({ auto: EXCEL, storedColumns: second, rows: 9, },);
				const { result, } = await runImport(fake, ["wb", file, "--sheet", "Second",],);
				expect(result,).toMatchObject({
					mode: "native",
					formatType: "excel",
					formatSource: "explicit",
					columns: second,
					rows: 9,
				},);
				expect(fake.detectBodies.map((b,) => b["detectPossibleFormats"],),).toEqual([true, false,],);
				expect(fake.datasets.get("wb",)?.["formatParams"],).toMatchObject({
					maxColumns: 100000,
					parseHeaderRow: true,
					sheetSelectionMode: "NAMES",
					sheets: "*Second",
				},);
			},);
		},
		20_000,
	);

	it(
		"--format-type with --format-params replaces a different detected type's parameters",
		async () => {
			await withTempDir(async (dir,) => {
				const file = path.join(dir, "stock.txt",);
				fs.writeFileSync(file, "0    name0          0\n1    name1          3\n",);
				const fixedColumns = [
					{ name: "col_0", type: "bigint", },
					{ name: "col_1", type: "string", },
					{ name: "col_2", type: "bigint", },
				];
				const fake = fakeDss({ auto: CSV, storedColumns: fixedColumns, rows: 2, },);
				const { result, } = await runImport(fake, [
					"stock",
					file,
					"--format-type",
					"fixed",
					"--format-params",
					'{"offsets":"0,5,15"}',
				],);
				expect(result,).toMatchObject({ formatType: "fixed", columns: fixedColumns, rows: 2, },);
				const stored = fake.datasets.get("stock",)?.["formatParams"] as Record<string, unknown>;
				expect(stored["offsets"],).toBe("0,5,15",);
				// The detected CSV parameters are not carried into the fixed-width format.
				expect(stored,).not.toHaveProperty("separator",);
			},);
		},
		20_000,
	);

	it("--root-path forces XML with the element path", async () => {
		await withTempDir(async (dir,) => {
			const file = path.join(dir, "items.xml",);
			fs.writeFileSync(file, "<root><item><id>1</id></item></root>",);
			const fake = fakeDss({
				auto: { ok: false, type: "xml", params: {}, errorMessage: "no record element", },
				storedColumns: [{ name: "id", type: "string", },],
				rows: 1,
			},);
			const { result, } = await runImport(fake, ["items", file, "--root-path", "/root/item",],);
			expect(result,).toMatchObject({
				formatType: "xml",
				formatParams: { rootPath: "/root/item", },
			},);
		},);
	}, 20_000,);

	it("refuses Parquet before any request, by extension or by signature", async () => {
		await withTempDir(async (dir,) => {
			const disguised = path.join(dir, "data.bin",);
			fs.copyFileSync(path.join(FIXTURES, "purchase_events.parquet",), disguised,);
			const fake = fakeDss({ auto: AVRO, },);
			for (
				const args of [
					["pq", path.join(FIXTURES, "purchase_events.parquet",), "--native",],
					["pq", disguised,],
					["pq", disguised, "--format-type", "parquet",],
				]
			) {
				const failure = await fail(fake, args,);
				expect(failure.code,).toBe(1,);
				const error = errorOf(failure.stdout,);
				expect(error.error,).toContain("not supported on non-HDFS",);
				expect(error.details,).toMatchObject({ failedStage: "validate", datasetCreated: false, },);
			}
			expect(fake.requests,).toEqual([],);
		},);
	}, 30_000,);

	it("refuses conflicting or unknown options before any request", async () => {
		await withTempDir(async (dir,) => {
			const file = path.join(dir, "a.xml",);
			fs.writeFileSync(file, "<r/>",);
			const schema = path.join(dir, "s.json",);
			fs.writeFileSync(schema, JSON.stringify({ columns: [{ name: "a", type: "string", },], },),);
			const fake = fakeDss({ auto: AVRO, },);
			const cases: Array<[string[], RegExp,]> = [
				[["--format", "csv", "--native",], /cannot be combined/,],
				[["--schema-file", schema,], /--schema-file applies to the canonical import/,],
				[["--sheet", "S", "--format-type", "xml",], /--sheet applies to excel/,],
				[
					["--format-type", "fixedWidth",],
					/Unknown --format-type "fixedWidth"; expected one of csv, fixed/,
				],
				[["--format-params", "[1]",], /Expected JSON object/,],
			];
			for (const [extra, message,] of cases) {
				const failure = await fail(fake, ["x", file, ...extra,],);
				expect(errorOf(failure.stdout,).error,).toMatch(message,);
			}
			expect(fake.requests,).toEqual([],);
		},);
	}, 30_000,);

	it("a failed detection is reported at the detect stage with a native recovery hint", async () => {
		await withTempDir(async (dir,) => {
			const file = path.join(dir, "x.dat",);
			fs.writeFileSync(file, "????",);
			const fake = fakeDss({ auto: { ok: false, errorMessage: "Unrecognized content", }, },);
			const failure = await fail(fake, ["x", file,],);
			expect(failure.code,).toBe(2,);
			const error = errorOf(failure.stdout,);
			expect(error.code,).toBe("ambiguous_outcome",);
			expect(error.error,).toContain("Unrecognized content",);
			expect(error.hint,).toContain("--format-type",);
			expect(error.details,).toMatchObject({
				failedStage: "detect",
				lastConfirmedStage: "upload",
				datasetCreated: true,
			},);
			// Nothing past the upload was written.
			expect(fake.writes().map((r,) => r.method,),).toEqual(["POST", "POST", "POST",],);
		},);
	}, 20_000,);

	it("warns when DSS reads no rows", async () => {
		await withTempDir(async (dir,) => {
			const file = path.join(dir, "e.avro",);
			fs.writeFileSync(file, "Obj\u0001",);
			const fake = fakeDss({ auto: AVRO, rows: 0, },);
			const { result, stderr, } = await runImport(fake, ["e", file,],);
			expect(result,).toMatchObject({ rows: 0, rowsExact: true, },);
			expect(stderr,).toContain("dataset_import_no_rows",);
		},);
	}, 20_000,);

	it(
		"dry-run checks the name with reads only; the plan is offline and matches apply's writes",
		async () => {
			await withTempDir(async () => {
				const file = path.join(FIXTURES, "purchase_events.xlsx",);
				const fake = fakeDss({ auto: EXCEL, rows: 1, },);
				const args = ["dataset", "import-file", "wb", file, "--sheet", "Second",];
				let plan: { requests: Array<{ method: string; endpoint: string; }>; } | undefined;
				await withCliServer(fake.handler, async (url,) => {
					const planned = await dss([...args, "--plan",], { env: cliEnv(url,), },);
					plan = JSON.parse(planned.stdout,) as NonNullable<typeof plan>;
					expect(fake.requests,).toEqual([],);
					const dry = await dss([...args, "--dry-run",], { env: cliEnv(url,), },);
					expect(JSON.parse(dry.stdout,),).toEqual({
						dryRun: true,
						action: "import-file",
						resource: "dataset",
						name: "wb",
						projectKey: "TEST",
						mode: "native",
						fileName: "purchase_events.xlsx",
						bytes: fs.statSync(file,).size,
						formatType: "excel",
						formatParams: { sheetSelectionMode: "NAMES", sheets: "*Second", },
						plannedStages: [
							"validate",
							"check",
							"create",
							"upload",
							"detect",
							"schema",
							"format",
							"verify",
						],
					},);
					expect(fake.writes(),).toEqual([],);
					await dss(args, { env: cliEnv(url,), },);
				},);
				const plannedWrites = plan!.requests.filter((r,) => r.method !== "GET",);
				expect(plannedWrites.map((r,) => `${r.method} ${r.endpoint}`,),).toEqual(
					fake.writes().map((r,) => `${r.method} ${r.path}`,),
				);
			},);
		},
		30_000,
	);
});

/** One CSV dataset `d` that, like DSS, drops `formatParams` when stored with an unknown formatType. */
function updateFake() {
	const requests: Recorded[] = [];
	let stored: Record<string, unknown> = {
		name: "d",
		type: "UploadedFiles",
		formatType: "csv",
		formatParams: { separator: ",", },
	};
	const handler = async (req: IncomingMessage, res: ServerResponse,) => {
		const chunks: Buffer[] = [];
		for await (const chunk of req) chunks.push(chunk as Buffer,);
		const body = Buffer.concat(chunks,);
		const url = new URL(req.url ?? "/", "http://localhost",);
		requests.push({ method: req.method ?? "GET", path: url.pathname, body, },);
		if (url.pathname !== `${BASE}/d`) {
			res.statusCode = 404;
			res.end("unexpected request",);
		} else if (req.method === "PUT") {
			stored = JSON.parse(body.toString(),) as Record<string, unknown>;
			if (!KNOWN.has(String(stored["formatType"],),)) delete stored["formatParams"];
			sendJson(res, {},);
		} else {
			sendJson(res, stored,);
		}
	};
	return { handler, requests, stored: () => stored, };
}

describe("dataset update formatType check", () => {
	it(
		"writes back the previous settings and fails with the known types when DSS does not know the formatType",
		async () => {
			const fake = updateFake();
			await withCliServer(fake.handler, async (url,) => {
				const failure = await dssFailure(
					["dataset", "update", "d", "--data", '{"formatType":"fixedWidth","formatParams":{}}',],
					{ env: cliEnv(url,), },
				);
				expect(failure.code,).toBe(1,);
				const error = errorOf(failure.stdout,);
				expect(error.code,).toBe("validation_failed",);
				expect(error.error,).toContain('formatType "fixedWidth"',);
				expect(error.hint,).toContain("csv, fixed, excel, json, xml, avro",);
				expect(error.details,).toMatchObject({ formatType: "fixedWidth", restored: true, },);
			},);
			expect(fake.stored(),).toMatchObject({ formatType: "csv", formatParams: { separator: ",", }, },);
			expect(fake.requests.filter((r,) => r.method === "PUT",).length,).toBe(2,);
		},
		20_000,
	);

	it("accepts a known formatType after one read-back", async () => {
		const fake = updateFake();
		await withCliServer(fake.handler, async (url,) => {
			const { stdout, } = await dss(
				[
					"dataset",
					"update",
					"d",
					"--data",
					'{"formatType":"fixed","formatParams":{"offsets":"0,5"}}',
				],
				{ env: cliEnv(url,), },
			);
			expect(JSON.parse(stdout,),).toEqual({ updated: "d", resource: "dataset", },);
		},);
		expect(fake.stored(),).toMatchObject({
			formatType: "fixed",
			formatParams: { offsets: "0,5", },
		},);
		expect(fake.requests.map((r,) => r.method,),).toEqual(["GET", "PUT", "GET",],);
	}, 20_000,);

	it("leaves a patch without formatType to a single GET and PUT", async () => {
		const fake = updateFake();
		await withCliServer(fake.handler, async (url,) => {
			await dss(["dataset", "update", "d", "--data", '{"description":"x"}',], { env: cliEnv(url,), },);
		},);
		expect(fake.requests.map((r,) => r.method,),).toEqual(["GET", "PUT",],);
	}, 20_000,);
});
