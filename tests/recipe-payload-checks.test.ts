import { describe, expect, it, } from "bun:test";
import { ClientValidationError, } from "../src/errors.js";
import {
	applyPivotPayload,
	applySplitPayload,
	pivotValueLimit,
} from "../src/resources/recipe-create.js";
import {
	canonicalRecipeType,
	droppedRecipeFields,
	newRecipeIssues,
	recipeDefinitionIssues,
	recipePayloadIssues,
} from "../src/resources/recipe-payload-checks.js";

const paths = (type: string, payload: unknown, recipe?: Record<string, unknown>,) =>
	recipePayloadIssues(type, JSON.stringify(payload,), recipe,).map((issue,) => issue.path,);

/** A shell recipe definition reading `orders` and writing `out`. */
function shell(params: Record<string, unknown>,) {
	return {
		type: "shell",
		params,
		inputs: { main: { items: [{ ref: "orders", },], }, },
		outputs: { main: { items: [{ ref: "out", },], }, },
	};
}

describe("recipe type names", () => {
	it("maps prepare to DSS's shaker, keeps real types and plugin types, and rejects guesses with suggestions", () => {
		expect(canonicalRecipeType("prepare",),).toBe("shaker",);
		expect(canonicalRecipeType("generate_features",),).toBe("generate_features",);
		expect(canonicalRecipeType("CustomCode_my-plugin_recipe",),).toBe("CustomCode_my-plugin_recipe",);
		for (const [guess, real,] of [
			["generatefeatures", "generate_features",],
			["extractfailedrows", "extract_failed_rows",],
		]) {
			try {
				canonicalRecipeType(guess,);
				throw new Error(`${guess} was accepted`,);
			} catch (error) {
				expect(error,).toBeInstanceOf(ClientValidationError,);
				expect((error as ClientValidationError).details?.suggestions,).toContain(real,);
			}
		}
		expect(() => canonicalRecipeType("filter",),).toThrow(ClientValidationError,);
	});
});

describe("visual payload fields DSS ignores or fails on", () => {
	it("window: partitioning must be partitioningColumns names on each window", () => {
		expect(paths("window", { windows: [{ enablePartitioning: true, partitioning: ["cat",], },], },),)
			.toEqual([
				"windows[0].partitioning",
			],);
		expect(paths("window", { windows: [{ partitioningColumns: [{ column: "cat", },], },], },),)
			.toEqual([
				"windows[0].partitioningColumns",
			],);
		expect(
			paths("window", {
				windows: [{
					enablePartitioning: true,
					partitioningColumns: ["cat",],
					orders: [{ column: "amount", desc: true, },],
				},],
			},),
		).toEqual([],);
	});

	it("topn: keys are strings, unlike grouping's {column} objects", () => {
		expect(paths("topn", { keys: [{ column: "cat", },], firstRows: 2, },),).toEqual(["keys",],);
		expect(
			paths("topn", { keys: ["cat",], firstRows: 2, orders: [{ column: "amount", desc: true, },], },),
		).toEqual([],);
		expect(paths("grouping", { keys: ["cat",], },),).toEqual(["keys[0]",],);
	});

	it("pivot: needs a value limit, rejects aggregation names, and accepts the documented shape", () => {
		expect(
			paths("pivot", {
				pivots: [{ keyColumns: ["cat",], valueColumns: [{ column: "amount", sum: true, },], },],
			},),
		)
			.toContain("pivots[0].valueLimit",);
		expect(
			paths("pivot", {
				pivots: [{
					keyColumns: ["cat",],
					valueColumns: [{ column: "amount", aggregation: "SUM", },],
					valueLimit: "TOP_N",
					topnLimit: 20,
				},],
			},),
		).toContain("pivots[0].valueColumns[0].aggregation",);
		expect(
			paths("pivot", {
				pivots: [{
					keyColumns: ["cat",],
					valueColumns: [{ column: "amount", sum: true, },],
					valueLimit: "EXPLICIT",
					explicitValues: [["a",], ["b",],],
				},],
			},),
		).toEqual([],);
	});

	it("split: needs a mode, and its list must point at existing outputs", () => {
		const twoOutputs = { outputs: { main: { items: [{ ref: "a", }, { ref: "b", },], }, }, };
		expect(paths("split", {}, twoOutputs,),).toContain("mode",);
		expect(
			paths(
				"split",
				{ mode: "RANDOM", randomSplits: [{ outputIndex: 0, share: 50, },], },
				twoOutputs,
			),
		).toEqual([],);
		expect(
			paths(
				"split",
				{ mode: "RANDOM", randomSplits: [{ outputIndex: 2, share: 50, },], },
				twoOutputs,
			),
		).not
			.toEqual([],);
	});

	it("code payloads and types without known shapes are never checked", () => {
		expect(recipePayloadIssues("python", "import dataiku\n",),).toEqual([],);
		expect(recipePayloadIssues("sync", "{}",),).toEqual([],);
	});

	it("shell: pipeInput is dropped; pipeIn must name an input dataset", () => {
		expect(
			recipeDefinitionIssues(shell({ pipeInput: "orders", pipeOutput: "out", },),).map((issue,) =>
				issue.path,
			),
		).toEqual([
			"recipe.params.pipeInput",
			"recipe.params.pipeOutput",
		],);
		expect(recipeDefinitionIssues(shell({ pipeIn: "out", },),).map((issue,) => issue.path,),).toEqual(
			[
				"recipe.params.pipeIn",
			],
		);
		expect(recipeDefinitionIssues(shell({ pipeIn: "orders", pipeOut: "out", },),),).toEqual([],);
	});

	it("only issues an edit introduces block it", () => {
		const old = [{ path: "keys", code: "wrong_shape" as const, message: "", },];
		const next = [...old, { path: "orders", code: "wrong_shape" as const, message: "", },];
		expect(newRecipeIssues(next, old,).map((issue,) => issue.path,),).toEqual(["orders",],);
	});
});

describe("readback comparison", () => {
	it("reports sent fields the server dropped or changed, not server-added or emptied ones", () => {
		const sent = {
			type: "shell",
			params: { pipeIn: "orders", pipeInput: "orders", tags: [], },
			versionTag: { v: 1, },
		};
		const stored = { type: "shell", params: { pipeIn: "orders", extra: 1, }, versionTag: { v: 2, }, };
		expect(droppedRecipeFields(sent, stored, new Set(["recipe.versionTag",],), "recipe",),).toEqual([
			{ path: "recipe.params.pipeInput", change: "dropped", sent: "orders", },
		],);
		expect(droppedRecipeFields({ mode: "RANDOM", }, { mode: "VALUES", },),).toEqual([
			{ path: "mode", change: "changed", sent: "RANDOM", stored: "VALUES", },
		],);
	});
});

describe("pivot and split create payloads", () => {
	it("parses every --pivot-values form", () => {
		expect(pivotValueLimit(undefined, 1,),).toEqual({ valueLimit: "TOP_N", topnLimit: 20, },);
		expect(pivotValueLimit("top_n:5", 1,),).toEqual({ valueLimit: "TOP_N", topnLimit: 5, },);
		expect(pivotValueLimit("AT_LEAST_N_OCC:3", 1,),).toEqual({
			valueLimit: "AT_LEAST_N_OCC",
			minOccLimit: 3,
		},);
		expect(pivotValueLimit("NO_LIMIT", 1,),).toEqual({ valueLimit: "NO_LIMIT", },);
		expect(pivotValueLimit("EXPLICIT:a, b", 1,),).toEqual({
			valueLimit: "EXPLICIT",
			explicitValues: [["a",], ["b",],],
		},);
		expect(() => pivotValueLimit("EXPLICIT:a", 2,),).toThrow(ClientValidationError,);
		expect(() => pivotValueLimit("AT_LEAST_N_OCC", 1,),).toThrow(ClientValidationError,);
		expect(() => pivotValueLimit("MIN_OCCURRENCES:2", 1,),).toThrow(ClientValidationError,);
	});

	it("replaces DSS's null pivot key column and missing value limit", () => {
		expect(applyPivotPayload({ pivots: [{ keyColumns: [null,], },], },).pivots,).toEqual([{
			keyColumns: [],
			valueColumns: [],
			explicitValues: [],
			valueLimit: "TOP_N",
			topnLimit: 20,
		},],);
	});

	it("sets a split mode and drops the remaining rows when the default output does not exist", () => {
		expect(applySplitPayload({}, 2,),).toEqual({ mode: "RANDOM", },);
		expect(applySplitPayload({ mode: "VALUES", defaultOutputIndex: 1, }, 1,),).toEqual({
			mode: "VALUES",
			defaultOutputIndex: -1,
		},);
	});
});
