import { describe, expect, it, } from "bun:test";
import type { IncomingMessage, ServerResponse, } from "./_harness.js";
import { cliEnv, dss, readBody, sendJson, withCliServer, } from "./_harness.js";

const P = "/public/api/projects/TEST";

interface StoredRecipe {
	recipe: Record<string, unknown>;
	payload: string;
	/** Other top-level document keys a GET returns (a PUT keeps only recipe and payload). */
	[key: string]: unknown;
}

interface MockDss {
	requests: string[];
	/** Bodies of POST /jobs/ requests. */
	jobs: Array<{ outputs: Array<{ id: string; }>; type: string; }>;
	recipes: Map<string, StoredRecipe>;
	datasets: Set<string>;
	handler: (req: IncomingMessage, res: ServerResponse,) => Promise<void>;
}

/**
 * A stateful slice of DSS: recipes and datasets live in memory.
 * `createdPayload` is what DSS stores for a new recipe of each type (DSS
 * creates pivot and split payloads unbuildable). `keepRecipeField` decides
 * which definition fields a PUT keeps (DSS drops unknown ones). `failPut`
 * fails recipe PUTs with a 400. `schemas` holds dataset columns (none when
 * absent); `jobState` is the state every job ends in (FAILED by default).
 */
function mockDss(opts: {
	datasets?: string[];
	recipes?: Record<string, StoredRecipe>;
	createdPayload?: Record<string, string>;
	keepRecipeField?: (key: string,) => boolean;
	failPut?: boolean;
	metadata?: Record<string, unknown>;
	zones?: Array<{ id: string; name: string; }>;
	schemas?: Record<string, Array<{ name: string; type: string; }>>;
	jobState?: "DONE" | "FAILED";
} = {},): MockDss {
	const requests: string[] = [];
	const jobs: MockDss["jobs"] = [];
	const jobState = opts.jobState ?? "FAILED";
	const recipes = new Map(Object.entries(opts.recipes ?? {},),);
	const datasets = new Set(opts.datasets ?? [],);
	let metadata = opts.metadata ?? {};
	const handler = async (req: IncomingMessage, res: ServerResponse,): Promise<void> => {
		const url = new URL(req.url ?? "/", "http://localhost",);
		const path = url.pathname;
		const body = await readBody(req,);
		requests.push(`${req.method} ${path}`,);
		const recipeMatch = /^\/public\/api\/projects\/TEST\/recipes\/([^/]+)$/.exec(path,);
		const datasetMatch = /^\/public\/api\/projects\/TEST\/datasets\/([^/]+)$/.exec(path,);
		const schemaMatch = /^\/public\/api\/projects\/TEST\/datasets\/([^/]+)\/schema$/.exec(path,);
		if (req.method === "GET" && path === `${P}/datasets/`) {
			sendJson(
				res,
				[...datasets,].map((name,) => ({ name, managed: true, params: { connection: "fs", }, }),),
			);
		} else if (req.method === "POST" && path === `${P}/datasets/managed`) {
			datasets.add((JSON.parse(body,) as { name: string; }).name,);
			sendJson(res, {},);
		} else if (req.method === "DELETE" && datasetMatch) {
			datasets.delete(decodeURIComponent(datasetMatch[1],),);
			sendJson(res, {},);
		} else if (req.method === "GET" && schemaMatch) {
			sendJson(res, { columns: opts.schemas?.[decodeURIComponent(schemaMatch[1],)] ?? [], },);
		} else if (req.method === "GET" && path === `${P}/datasets/orders/metadata`) {
			sendJson(res, metadata,);
		} else if (req.method === "PUT" && path === `${P}/datasets/orders/metadata`) {
			const next = JSON.parse(body,) as Record<string, unknown>;
			if (!("checklists" in next)) {
				sendJson(
					res,
					{ errorType: "IllegalArgumentException", message: "checklists are missing", },
					400,
				);
				return;
			}
			metadata = next;
			sendJson(res, metadata,);
		} else if (req.method === "POST" && path === `${P}/recipes/`) {
			const { recipePrototype, } = JSON.parse(body,) as { recipePrototype: Record<string, unknown>; };
			const missing = Object.values(
				recipePrototype.outputs as Record<string, { items: Array<{ ref: string; }>; }>,
			)
				.flatMap((role,) => role.items.map((item,) => item.ref,),)
				.filter((ref,) => !datasets.has(ref,),);
			// DSS creates a single missing output itself; a split's missing outputs 404.
			if (recipePrototype.type === "split" && missing.length > 0) {
				sendJson(res, { message: "Dataiku instance not found", }, 404,);
				return;
			}
			for (const ref of missing) datasets.add(ref,);
			const name = String(recipePrototype.name,);
			const type = String(recipePrototype.type,);
			recipes.set(name, { recipe: recipePrototype, payload: opts.createdPayload?.[type] ?? "{}", },);
			sendJson(res, { name, },);
		} else if (req.method === "GET" && recipeMatch) {
			const stored = recipes.get(decodeURIComponent(recipeMatch[1],),);
			if (!stored) {
				sendJson(res, { message: "not found", }, 404,);
				return;
			}
			sendJson(res, stored,);
		} else if (req.method === "PUT" && recipeMatch) {
			if (opts.failPut) {
				sendJson(res, { errorType: "IllegalArgumentException", message: "bad settings", }, 400,);
				return;
			}
			const next = JSON.parse(body,) as StoredRecipe;
			const keep = opts.keepRecipeField ?? (() => true);
			recipes.set(decodeURIComponent(recipeMatch[1],), {
				recipe: Object.fromEntries(Object.entries(next.recipe,).filter(([key,],) => keep(key,),),),
				payload: next.payload,
			},);
			sendJson(res, {},);
		} else if (req.method === "DELETE" && recipeMatch) {
			recipes.delete(decodeURIComponent(recipeMatch[1],),);
			sendJson(res, {},);
		} else if (req.method === "GET" && path.endsWith("/schema-update",)) {
			sendJson(res, { computables: [], },);
		} else if (req.method === "GET" && path === `${P}/flow/graph/`) {
			sendJson(res, {},);
		} else if (req.method === "GET" && path === `${P}/flow/zones`) {
			sendJson(res, opts.zones ?? [],);
		} else if (req.method === "GET" && path === `${P}/managedfolders/`) {
			sendJson(res, [],);
		} else if (req.method === "POST" && path === `${P}/jobs/`) {
			jobs.push(JSON.parse(body,) as MockDss["jobs"][number],);
			sendJson(res, { id: "JOB9", },);
		} else if (req.method === "GET" && path === `${P}/jobs/JOB9/log/`) {
			res.setHeader("content-type", "text/plain",);
			res.end("[INFO] boom\n",);
		} else if (req.method === "GET" && path === `${P}/jobs/JOB9/`) {
			const done = jobState === "DONE" ? 1 : 0;
			sendJson(res, {
				baseStatus: { def: { id: "JOB9", type: "NON_RECURSIVE_FORCED_BUILD", }, state: jobState, },
				globalState: { done, failed: 1 - done, total: 1, },
			},);
		} else {
			res.statusCode = 404;
			res.end(`unexpected request ${req.method} ${path}`,);
		}
	};
	return { requests, jobs, recipes, datasets, handler, };
}

async function run(mock: MockDss, args: string[],) {
	let outcome = { code: 0 as number | null, stdout: "", stderr: "", };
	await withCliServer(mock.handler, async (url,) => {
		try {
			outcome = { code: 0, ...(await dss(args, { env: cliEnv(url,), },)), };
		} catch (error) {
			outcome = error as typeof outcome;
		}
	},);
	return { ...outcome, result: JSON.parse(outcome.stdout,) as Record<string, unknown>, };
}

function storedPayload(mock: MockDss, name: string,): Record<string, unknown> {
	return JSON.parse(mock.recipes.get(name,)!.payload,) as Record<string, unknown>;
}

describe("recipe create: pivot and split payloads DSS can build", () => {
	it("writes the pivot keys, aggregates, row keys and value limit, and skips the pre-build schema update", async () => {
		const mock = mockDss({
			datasets: ["orders",],
			createdPayload: { pivot: '{"pivots":[{"keyColumns":[null]}]}', },
		},);
		const { code, stderr, result, } = await run(mock, [
			"recipe",
			"create",
			"--type",
			"pivot",
			"--name",
			"piv",
			"--input",
			"orders",
			"--output",
			"by_cat",
			"--pivot-on",
			"cat",
			"--group-by",
			"region",
			"--aggregate",
			"amount:sum",
			"--pivot-values",
			"AT_LEAST_N_OCC:2",
		],);
		expect(code,).toBe(0,);
		expect(result,).toMatchObject({ buildable: true, outputSchemaComputedAtBuild: true, },);
		expect(result,).not.toHaveProperty("payloadIssues",);
		expect(stderr,).not.toContain("recipe_output_schema_not_computed",);
		expect(mock.requests.some((request,) => request.endsWith("/schema-update",),),).toBe(false,);
		const payload = storedPayload(mock, "piv",);
		expect(payload,).toMatchObject({
			identifierColumnsSelection: "EXPLICIT",
			explicitIdentifiers: ["region",],
		},);
		expect((payload.pivots as unknown[])[0],).toMatchObject({
			keyColumns: ["cat",],
			valueColumns: [{ column: "amount", sum: true, },],
			valueLimit: "AT_LEAST_N_OCC",
			minOccLimit: 2,
		},);
	});

	it("gives a flag-less pivot the UI's TOP_N 20 value limit instead of DSS's null key column", async () => {
		const mock = mockDss({
			datasets: ["orders",],
			createdPayload: { pivot: '{"pivots":[{"keyColumns":[null]}]}', },
		},);
		const { code, result, } = await run(mock, [
			"recipe",
			"create",
			"--type",
			"pivot",
			"--name",
			"piv",
			"--input",
			"orders",
			"--output",
			"by_cat",
		],);
		expect(code,).toBe(0,);
		expect((storedPayload(mock, "piv",).pivots as unknown[])[0],).toMatchObject({
			keyColumns: [],
			valueLimit: "TOP_N",
			topnLimit: 20,
		},);
		// No key column yet: reported as not buildable, with the field to set.
		expect(result.buildable,).toBe(false,);
		expect(JSON.stringify(result.payloadIssues,),).toContain("keyColumns",);
	});

	it("parses EXPLICIT values into one tuple per value and rejects a bad limit before any request", async () => {
		const mock = mockDss({ datasets: ["orders",], createdPayload: { pivot: "{}", }, },);
		await run(mock, [
			"recipe",
			"create",
			"--type",
			"pivot",
			"--name",
			"piv",
			"--input",
			"orders",
			"--output",
			"by_cat",
			"--pivot-on",
			"cat",
			"--pivot-values",
			"EXPLICIT:a,b",
		],);
		expect((storedPayload(mock, "piv",).pivots as unknown[])[0],).toMatchObject({
			valueLimit: "EXPLICIT",
			explicitValues: [["a",], ["b",],],
		},);

		const untouched = mockDss();
		const bad = await run(untouched, [
			"recipe",
			"create",
			"--type",
			"pivot",
			"--input",
			"orders",
			"--output",
			"by_cat",
			"--pivot-on",
			"cat",
			"--pivot-values",
			"TOP_N:zero",
		],);
		expect(bad.code,).toBe(1,);
		expect(bad.result.code,).toBe("validation_failed",);
		expect(untouched.requests,).toEqual([],);
	});

	it("creates every split output before the recipe and sets a split mode", async () => {
		const mock = mockDss({
			datasets: ["orders",],
			createdPayload: { split: '{"defaultOutputIndex":1}', },
		},);
		const { code, result, } = await run(mock, [
			"recipe",
			"create",
			"--type",
			"split",
			"--name",
			"sp",
			"--input",
			"orders",
			"--output",
			"part_a,part_b",
			"--output-connection",
			"fs",
		],);
		expect(code,).toBe(0,);
		expect(result,).toMatchObject({ createdDatasets: ["part_a", "part_b",], buildable: true, },);
		const recipeCreate = mock.requests.indexOf(`POST ${P}/recipes/`,);
		expect(mock.requests.filter((request,) => request === `POST ${P}/datasets/managed`,).length,)
			.toBe(2,);
		expect(mock.requests.lastIndexOf(`POST ${P}/datasets/managed`,),).toBeLessThan(recipeCreate,);
		const outputs = mock.recipes.get("sp",)!.recipe.outputs as {
			main: { items: Array<{ ref: string; }>; };
		};
		expect(outputs.main.items.map((item,) => item.ref,),).toEqual(["part_a", "part_b",],);
		expect(storedPayload(mock, "sp",),).toMatchObject({ mode: "RANDOM", defaultOutputIndex: 1, },);
	});

	it("builds every split output in one job with --build, and points an unbuilt split at recipe run", async () => {
		const splitArgs = [
			"recipe",
			"create",
			"--type",
			"split",
			"--name",
			"sp",
			"--input",
			"orders",
			"--output",
			"part_a,part_b",
			"--output-connection",
			"fs",
			"--project-key",
			"TEST",
		];
		const built = mockDss({
			datasets: ["orders",],
			createdPayload: { split: "{}", },
			jobState: "DONE",
			schemas: {
				part_a: [{ name: "a", type: "string", },],
				part_b: [{ name: "a", type: "string", },],
			},
		},);
		const { code, stderr, result, } = await run(built, [...splitArgs, "--build",],);
		expect(code,).toBe(0,);
		expect(result.build,).toMatchObject({ success: true, outputs: ["part_a", "part_b",], },);
		expect(built.jobs,).toHaveLength(1,);
		expect(built.jobs[0],).toMatchObject({
			type: "RECURSIVE_BUILD",
			outputs: [{ id: "part_a", }, { id: "part_b", },],
		},);
		expect(stderr,).not.toContain("built_dataset_has_no_columns",);

		const unbuilt = mockDss({ datasets: ["orders",], createdPayload: { split: "{}", }, },);
		const created = await run(unbuilt, splitArgs,);
		expect(created.result.next,).toEqual([[
			"dss",
			"recipe",
			"run",
			"sp",
			"--build-mode",
			"RECURSIVE_BUILD",
			"--wait",
			"--summary",
			"--project-key",
			"TEST",
		],],);
		expect(unbuilt.jobs,).toEqual([],);
	});

	it("plans the managed datasets a split create makes before the recipe, and a build of every output", async () => {
		const { stdout, } = await dss([
			"recipe",
			"create",
			"--type",
			"split",
			"--name",
			"sp",
			"--input",
			"orders",
			"--output",
			"part_a,part_b",
			"--output-connection",
			"fs",
			"--build",
			"--plan",
			"--project-key",
			"TEST",
		], { env: cliEnv("http://127.0.0.1:1",), },);
		const plan = JSON.parse(stdout,) as { requests: Array<Record<string, unknown>>; };
		const requests = plan.requests;
		const datasetCreates = requests.filter((request,) =>
			request.endpoint === `${P}/datasets/managed`,
		);
		expect(datasetCreates.map((request,) => request.payload,),).toEqual([
			{ name: "part_a", creationSettings: { connectionId: "fs", }, },
			{ name: "part_b", creationSettings: { connectionId: "fs", }, },
		],);
		const recipeCreate = requests.findIndex((request,) =>
			request.method === "POST" && request.endpoint === `${P}/recipes/`,
		);
		expect(requests.indexOf(datasetCreates[1],),).toBeLessThan(recipeCreate,);
		expect(requests.at(-1,),).toMatchObject({
			endpoint: `${P}/jobs/`,
			payload: { type: "RECURSIVE_BUILD", outputs: [{ id: "part_a", }, { id: "part_b", },], },
		},);
	});

	it("deletes the recipe and the datasets it created when configuring the new recipe fails", async () => {
		const mock = mockDss({
			datasets: ["orders",],
			createdPayload: { split: "{}", },
			failPut: true,
		},);
		const { code, result, } = await run(mock, [
			"recipe",
			"create",
			"--type",
			"split",
			"--name",
			"sp",
			"--input",
			"orders",
			"--output",
			"part_a,part_b",
			"--output-connection",
			"fs",
		],);
		expect(code,).not.toBe(0,);
		expect(result.details,).toMatchObject({
			createdRecipe: "sp",
			createdRecipeDeleted: true,
			createdDatasetsDeleted: ["part_a", "part_b",],
		},);
		expect(mock.recipes.has("sp",),).toBe(false,);
		expect([...mock.datasets,],).toEqual(["orders",],);
	});
});

describe("recipe create: types, fuzzy distances and zones", () => {
	it("rejects an unknown recipe type locally with the DSS type names it resembles", async () => {
		const mock = mockDss();
		for (const [type, suggestion,] of [
			["generatefeatures", "generate_features",],
			["extractfailedrows", "extract_failed_rows",],
		]) {
			const { code, result, } = await run(mock, [
				"recipe",
				"create",
				"--type",
				type,
				"--input",
				"a",
				"--output",
				"b",
			],);
			expect(code,).toBe(1,);
			expect(result,).toMatchObject({ code: "invalid_enum", details: { type, }, },);
			expect(result.details,).toMatchObject({ suggestions: expect.arrayContaining([suggestion,],), },);
			expect(String(result.hint,),).toContain("recipe list-types",);
		}
		expect(mock.requests,).toEqual([],);
	});

	it("lists recipe types and payload shapes without credentials or DSS", async () => {
		const { stdout, } = await dss(["recipe", "list-types",], {
			env: { PATH: process.env.PATH, HOME: process.env.HOME, DATAIKU_DISABLE_ENV: "1", },
		},);
		const result = JSON.parse(stdout,) as {
			types: string[];
			payloadShapes: Record<string, unknown>;
		};
		expect(result.types,).toEqual(
			expect.arrayContaining([
				"generate_features",
				"extract_failed_rows",
				"topn",
				"vstack",
				"fuzzyjoin",
			],),
		);
		expect(result.types,).not.toContain("filter",);
		expect(Object.keys(result.payloadShapes,),).toEqual(
			expect.arrayContaining(["window", "topn", "pivot", "split", "shell",],),
		);
	});

	it("stores DAMERAU_LEVENSHTEIN as LEVENSHTEIN and maps LEFT_COL=RIGHT_COL to the two sides", async () => {
		const mock = mockDss({
			datasets: ["orders", "ref", "fz",],
			createdPayload: { fuzzyjoin: "{}", },
		},);
		const { code, result, } = await run(mock, [
			"recipe",
			"create",
			"--type",
			"fuzzyjoin",
			"--name",
			"fz1",
			"--input",
			"orders,ref",
			"--output",
			"fz",
			"--fuzzy-on",
			"cat=cat_name",
			"--fuzzy-distance",
			"DAMERAU_LEVENSHTEIN",
		],);
		expect(code,).toBe(0,);
		expect(result.fuzzyDistanceType,).toBe("LEVENSHTEIN",);
		const joins = storedPayload(mock, "fz1",).joins as Array<{ on: unknown[]; }>;
		expect(joins[0].on[0],).toMatchObject({
			column1: { name: "cat", table: 0, },
			column2: { name: "cat_name", table: 1, },
			fuzzyMatchDesc: { distanceType: "LEVENSHTEIN", },
		},);
	});

	it("says a missing --zone does not exist and how to create it", async () => {
		const mock = mockDss({ zones: [{ id: "default", name: "Default", },], },);
		const { code, result, } = await run(mock, [
			"recipe",
			"create",
			"--type",
			"sync",
			"--input",
			"orders",
			"--output",
			"out",
			"--zone",
			"Staging",
		],);
		expect(code,).toBe(1,);
		expect(result,).toMatchObject({
			code: "not_found",
			details: { zone: "Staging", existingZones: ["Default",], },
		},);
		expect(String(result.error,),).toContain("does not exist",);
		expect(String(result.hint,),).toContain('dss flow-zone create --name "Staging"',);
		expect(mock.requests.some((request,) => request.startsWith("POST",),),).toBe(false,);
	});
});

/** A shell recipe reading `orders` and writing `out`, with no pipes set. */
function shellRecipe(): Record<string, StoredRecipe> {
	return {
		sh1: {
			recipe: {
				name: "sh1",
				type: "shell",
				params: {},
				inputs: { main: { items: [{ ref: "orders", },], }, },
				outputs: { main: { items: [{ ref: "out", },], }, },
			},
			payload: "cat",
		},
	};
}

describe("shell recipes: pipes and empty outputs", () => {
	const shellArgs = [
		"recipe",
		"create",
		"--type",
		"shell",
		"--name",
		"sh",
		"--input",
		"orders",
		"--output",
		"out",
	];

	it("pipes the sole input and output, and infers the schema of an output that has none", async () => {
		const mock = mockDss({ datasets: ["orders",], },);
		const { code, result, } = await run(mock, shellArgs,);
		expect(code,).toBe(0,);
		expect(result.shellParams,).toEqual({
			pipeIn: "orders",
			pipeOut: "out",
			autoInferSchema: true,
		},);
		expect(mock.recipes.get("sh",)!.recipe.params,).toEqual({
			pipeIn: "orders",
			pipeOut: "out",
			autoInferSchema: true,
		},);

		// An output that already has columns keeps DSS's autoInferSchema default.
		const typed = mockDss({
			datasets: ["orders", "out",],
			schemas: { out: [{ name: "a", type: "string", },], },
		},);
		await run(typed, shellArgs,);
		expect(typed.recipes.get("sh",)!.recipe.params,).toEqual({ pipeIn: "orders", pipeOut: "out", },);
	});

	it("warns when a shell run ends DONE with no output columns, naming the param to set", async () => {
		const recipes = shellRecipe();
		recipes.sh1.recipe.params = { pipeIn: "orders", pipeOut: "out", autoInferSchema: false, };
		const mock = mockDss({ datasets: ["orders", "out",], recipes, jobState: "DONE", },);
		const noSchema = await run(mock, ["recipe", "run", "sh1", "--wait",],);
		expect(noSchema.code,).toBe(0,);
		expect(noSchema.result,).toMatchObject({ success: true, },);
		expect(noSchema.stderr,).toContain("built_dataset_has_no_columns",);
		expect(noSchema.stderr,).toContain('{\\"autoInferSchema\\":true}',);

		const unpiped = mockDss({
			datasets: ["orders", "out",],
			recipes: shellRecipe(),
			jobState: "DONE",
		},);
		const { stderr, } = await run(unpiped, ["recipe", "run", "sh1", "--wait",],);
		expect(stderr,).toContain("pipeOut is unset",);
		expect(stderr,).toContain('{\\"pipeOut\\":\\"out\\"}',);
	});
});

describe("recipe set-payload and update: fields DSS ignores", () => {
	it("refuses a window payload with `partitioning` before any write, and writes it with --force", async () => {
		const payload = '{"windows":[{"enablePartitioning":true,"partitioning":["cat"]}]}';
		const mock = mockDss({
			recipes: { w1: { recipe: { name: "w1", type: "window", }, payload: '{"windows":[{}]}', }, },
		},);
		const refused = await run(mock, [
			"recipe",
			"set-payload",
			"w1",
			"--old",
			'"windows":[{}]',
			"--new",
			payload.slice(1, -1,),
			"--no-backup",
		],);
		expect(refused.code,).toBe(1,);
		expect(refused.result.code,).toBe("validation_failed",);
		expect(JSON.stringify(refused.result.details,),).toContain("partitioningColumns",);
		expect(mock.requests.some((request,) => request.startsWith("PUT",),),).toBe(false,);

		const forced = await run(mock, [
			"recipe",
			"set-payload",
			"w1",
			"--old",
			'"windows":[{}]',
			"--new",
			payload.slice(1, -1,),
			"--no-backup",
			"--force",
		],);
		expect(forced.code,).toBe(0,);
		expect(forced.result,).toHaveProperty("payloadIssues",);
		expect(mock.recipes.get("w1",)!.payload,).toBe(payload,);
	});

	it("refuses shell pipeInput/pipeOutput and reports a definition field DSS dropped on write", async () => {
		const wrong = mockDss({ recipes: shellRecipe(), },);
		const refused = await run(wrong, [
			"recipe",
			"update",
			"sh1",
			"--data",
			'{"recipe":{"params":{"pipeInput":"orders"}}}',
		],);
		expect(refused.code,).toBe(1,);
		expect(JSON.stringify(refused.result.details,),).toContain("pipeIn",);
		expect(wrong.requests.some((request,) => request.startsWith("PUT",),),).toBe(false,);

		// A valid write whose field the server does not keep is reported after the readback.
		const dropping = mockDss({
			recipes: shellRecipe(),
			keepRecipeField: (key,) => key !== "neverStored",
		},);
		const written = await run(dropping, [
			"recipe",
			"update",
			"sh1",
			"--data",
			'{"recipe":{"params":{"pipeIn":"orders"},"neverStored":"x"}}',
		],);
		expect(written.code,).toBe(0,);
		expect(written.result.droppedFields,).toEqual([{
			path: "recipe.neverStored",
			change: "dropped",
			sent: "x",
		},],);
		expect(written.stderr,).toContain("recipe_fields_dropped",);
	});

	it("refuses top-level recipe fields before writing and reports a top-level field DSS dropped", async () => {
		const mock = mockDss({ recipes: shellRecipe(), },);
		const refused = await run(mock, ["recipe", "update", "sh1", "--data", '{"description":"d"}',],);
		expect(refused.code,).toBe(1,);
		expect(refused.result,).toMatchObject({
			code: "validation_failed",
			details: { fields: ["description",], },
		},);
		expect(String(refused.result.error,),).toContain('{"recipe":{"description":"d"}}',);
		expect(mock.requests.some((request,) => request.startsWith("PUT",),),).toBe(false,);

		// A top-level key the stored document has is writable, and its loss is read back.
		const recipes = shellRecipe();
		recipes.sh1.extra = 1;
		const dropping = mockDss({ recipes, },);
		const written = await run(dropping, ["recipe", "update", "sh1", "--data", '{"extra":2}',],);
		expect(written.code,).toBe(0,);
		expect(written.result.droppedFields,).toEqual([{ path: "extra", change: "dropped", sent: 2, },],);
	});

	it("explains that a visual recipe keeps its settings in the definition when get-payload finds none", async () => {
		const mock = mockDss({
			recipes: { s1: { recipe: { name: "s1", type: "sync", params: {}, }, payload: "", }, },
		},);
		const { code, result, } = await run(mock, ["recipe", "get-payload", "s1",],);
		expect(code,).toBe(1,);
		expect(String(result.error,),).toContain("visual sync recipe",);
		expect(String(result.error,),).not.toContain("no code payload",);
		expect(String(result.hint,),).toContain("dss recipe get s1",);
	});
});

describe("recipe run --wait --summary", () => {
	it("puts the failed job's jobId and state at the top level, where a success has them", async () => {
		const mock = mockDss({
			datasets: ["orders", "out",],
			recipes: {
				s1: {
					recipe: {
						name: "s1",
						type: "sync",
						inputs: { main: { items: [{ ref: "orders", },], }, },
						outputs: { main: { items: [{ ref: "out", },], }, },
					},
					payload: "",
				},
			},
		},);
		const { code, result, } = await run(mock, ["recipe", "run", "s1", "--wait", "--summary",],);
		expect(code,).toBe(4,);
		expect(result,).toMatchObject({ type: "error", jobId: "JOB9", state: "FAILED", },);
	});
});

describe("dataset metadata-set --merge", () => {
	const current = {
		label: "Orders",
		tags: ["prod",],
		checklists: { checklists: [], },
		custom: { kv: {}, },
	};

	it("sends the current metadata with only the given fields replaced", async () => {
		const mock = mockDss({ metadata: current, },);
		const { code, result, } = await run(mock, [
			"dataset",
			"metadata-set",
			"orders",
			"--data",
			'{"description":"Cleaned"}',
			"--merge",
		],);
		expect(code,).toBe(0,);
		expect(result.metadata,).toEqual({ ...current, description: "Cleaned", },);
	});

	it("points a rejected partial replace at --merge", async () => {
		const mock = mockDss({ metadata: current, },);
		const { code, result, } = await run(mock, [
			"dataset",
			"metadata-set",
			"orders",
			"--data",
			'{"description":"Cleaned"}',
		],);
		expect(code,).not.toBe(0,);
		expect(String(result.hint,),).toContain("--merge",);
	});
});
