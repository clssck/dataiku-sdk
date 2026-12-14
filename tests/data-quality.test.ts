import { describe, expect, it, } from "bun:test";
import { createServer, type IncomingMessage, type ServerResponse, } from "node:http";
import { DataikuClient, } from "../src/client.js";
import { ClientValidationError, DataikuError, } from "../src/errors.js";
import {
	DATA_QUALITY_RULE_TYPES,
	validateDataQualityRule,
	validateDataQualityRulePatch,
} from "../src/resources/data-quality-rule-types.js";
import { DataQualityResource, } from "../src/resources/data-quality.js";

function sendJson(res: ServerResponse, body: unknown, status = 200,): void {
	res.statusCode = status;
	res.setHeader("Content-Type", "application/json",);
	res.end(JSON.stringify(body,),);
}

function createClient(url: string,): DataikuClient {
	return new DataikuClient({
		url,
		apiKey: "test-key",
		projectKey: "TEST",
	},);
}

async function withServer(
	handler: (req: IncomingMessage, res: ServerResponse,) => Promise<void> | void,
	run: (url: string,) => Promise<void>,
): Promise<void> {
	const server = createServer((req, res,) => {
		void Promise.resolve(handler(req, res,),).catch((error: unknown,) => {
			res.statusCode = 500;
			res.end(error instanceof Error ? error.message : String(error,),);
		},);
	},);

	await new Promise<void>((resolvePromise, rejectPromise,) => {
		server.listen(0, "127.0.0.1", (error?: Error,) => {
			if (error) {
				rejectPromise(error,);
				return;
			}
			resolvePromise();
		},);
	},);

	const address = server.address();
	if (!address || typeof address === "string") {
		throw new Error("Test server did not bind to a TCP address.",);
	}
	const url = `http://127.0.0.1:${String(address.port,)}`;
	try {
		await run(url,);
	} finally {
		await new Promise<void>((resolvePromise, rejectPromise,) => {
			server.close((error,) => {
				if (error) {
					rejectPromise(error,);
					return;
				}
				resolvePromise();
			},);
		},);
	}
}

describe("DataQualityResource", () => {
	it("gets dataset status from the status-by-partition endpoint", async () => {
		const status = { outcome: "SUCCESS", partition: "NP", };
		const requests: string[] = [];

		await withServer((req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			sendJson(res, status,);
		}, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			await expect(resource.status("orders/table", "ALT/PROJECT",),).resolves.toEqual(status,);
		},);

		expect(requests,).toEqual([
			"GET /public/api/projects/ALT%2FPROJECT/datasets/orders%2Ftable/data-quality/status-by-partition",
		],);
	});

	it("returns the matching data quality rule from the rules collection", async () => {
		const rule = {
			id: "rule-1",
			type: "RecordCountInRangeRule",
			displayName: "Has rows",
			softMinimum: 1,
			softMinimumEnabled: true,
		};
		const requests: string[] = [];

		await withServer((req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			sendJson(res, {
				monitor: { enabled: true, },
				checks: [rule,],
				displayedState: { status: "OK", },
			},);
		}, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			await expect(resource.getRule("orders", "rule-1",),).resolves.toEqual(rule,);
		},);

		expect(requests,).toEqual([
			"GET /public/api/projects/TEST/datasets/orders/data-quality/rules",
		],);
	});

	it("classifies absent data quality rules as not_found", async () => {
		const requests: string[] = [];

		await withServer((req, res,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			sendJson(res, {
				monitor: { enabled: true, },
				checks: [{ id: "other-rule", type: "RecordCountInRangeRule", displayName: "Other", },],
				displayedState: { status: "OK", },
			},);
		}, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			const error = await resource.getRule("orders", "missing-rule",).catch((caught: unknown,) =>
				caught,
			);
			expect(error,).toBeInstanceOf(DataikuError,);
			if (!(error instanceof DataikuError)) throw error;
			expect(error.category,).toBe("not_found",);
			expect(error.status,).toBe(404,);
		},);

		expect(requests,).toEqual([
			"GET /public/api/projects/TEST/datasets/orders/data-quality/rules",
		],);
	});
});

const RULES_PATH = "/public/api/projects/TEST/datasets/orders/data-quality/rules";

async function readJson(req: IncomingMessage,): Promise<Record<string, unknown>> {
	let body = "";
	for await (const chunk of req) body += String(chunk,);
	return JSON.parse(body,) as Record<string, unknown>;
}

function canonical(body: Record<string, unknown>,): Record<string, unknown> {
	const { bogus: _bogus, ...kept } = body;
	if (kept.type === "ColumnNotEmptyRule" && kept.thresholdType === "ENTIRE_COLUMN") {
		delete kept.thresholdType;
	}
	return { computeOnBuildMode: "PARTITION", enabled: true, ...kept, };
}

/**
 * A DSS-like rule store: like DSS 15, it discards fields it does not know
 * (here `bogus`), drops an unknown thresholdType, fills defaults, answers a PUT
 * with an empty body, and omits the server-derived id from a numericRange
 * create response.
 */
function canonicalRuleStore(requests: string[],) {
	const rules: Record<string, unknown>[] = [];
	return {
		rules,
		handler: async (req: IncomingMessage, res: ServerResponse,) => {
			requests.push(`${req.method ?? ""} ${req.url ?? ""}`,);
			const path = new URL(req.url ?? "/", "http://localhost",).pathname;
			if (req.method === "GET" && path === RULES_PATH) {
				sendJson(res, { checks: rules, },);
				return;
			}
			if (req.method === "POST" && path === RULES_PATH) {
				const stored = canonical(await readJson(req,),);
				if (stored.type === "custom_missing_plugin") {
					sendJson(res, {
						errorType: "com.dataiku.common.server.DKUControllerBase$MalformedRequestException",
						message: "Could not parse a DataQualityRule from request body",
						detailedMessage:
							'Could not parse a DataQualityRule from request body, caused by: JsonParseException: Cannot deserialize AbstractPolyJsonableCheck: unknown type "custom_missing_plugin" at $.type (possible type values are: "external", "valueSet", "numericRange")',
					}, 400,);
					return;
				}
				if (typeof stored.id === "string") {
					rules.push(stored,);
					sendJson(res, stored,);
					return;
				}
				const { id: _id, ...response } = stored;
				rules.push({ ...response, id: `Metric in range of ${String(stored.metricId,)}`, },);
				sendJson(res, response,);
				return;
			}
			const ruleId = path.startsWith(`${RULES_PATH}/`,)
				? decodeURIComponent(path.slice(RULES_PATH.length + 1,),)
				: undefined;
			if (req.method === "PUT" && ruleId !== undefined) {
				const index = rules.findIndex((rule,) => rule.id === ruleId,);
				rules[index] = canonical(await readJson(req,),);
				res.statusCode = 200;
				res.end();
				return;
			}
			res.statusCode = 404;
			res.end(`unexpected ${req.method ?? ""} ${path}`,);
		},
	};
}

function validationError(run: () => unknown,): ClientValidationError {
	try {
		run();
	} catch (error) {
		if (error instanceof ClientValidationError) return error;
		throw error;
	}
	throw new Error("expected a ClientValidationError",);
}

describe("data quality rule validation", () => {
	it("accepts every catalog example and the six rule types agents use", () => {
		for (const spec of DATA_QUALITY_RULE_TYPES) {
			expect(() => validateDataQualityRule({ ...spec.example, },), spec.type,).not.toThrow();
		}
		for (
			const rule of [
				{ type: "RecordCountInRangeRule", minimum: 1, minimumEnabled: true, },
				{ type: "ColumnUniqueValuesRule", columns: ["id",], thresholdType: "ENTIRE_COLUMN", },
				{ type: "ColumnNotEmptyRule", columns: ["name",], thresholdType: "ENTIRE_COLUMN_NOT_EMPTY", },
				{ type: "ColumnMinInRangeRule", columns: ["amount",], minimum: 0, minimumEnabled: true, },
				{ type: "ValuesInRangeRule", columns: ["amount",], maximum: 100, maximumEnabled: true, },
				{ type: "ValuesInSetRule", columns: ["region",], valueSet: ["N", "S",], },
				{ type: "custom_myplugin_rule", config: {}, },
			]
		) {
			expect(() => validateDataQualityRule(rule,), rule.type,).not.toThrow();
		}
	});

	it("rejects plausible but wrong type names and suggests the real one", () => {
		const reordered = validationError(() =>
			validateDataQualityRule({ type: "ColumnValuesUniqueRule", },),
		);
		expect(reordered.code,).toBe("invalid_enum",);
		expect(reordered.details?.suggestions,).toEqual(["ColumnUniqueValuesRule",],);
		expect(reordered.message,).toContain("ValuesInSetRule",);
		const extraWord = validationError(() =>
			validateDataQualityRule({ type: "ColumnValuesInSetRule", },),
		);
		expect(extraWord.details?.suggestions,).toContain("ValuesInSetRule",);
		expect(validationError(() => validateDataQualityRule({ displayName: "no type", },),).details,)
			.toEqual({
				field: "type",
			},);
	});

	it("requires thresholdType and rejects values DSS would silently drop", () => {
		const missing = validationError(() =>
			validateDataQualityRule({ type: "ColumnNotEmptyRule", columns: ["name",], },),
		);
		expect(missing.details,).toMatchObject({
			type: "ColumnNotEmptyRule",
			missing: ["thresholdType",],
			allowed: {
				thresholdType: ["ENTIRE_COLUMN_NOT_EMPTY", "MAX_COUNT_EMPTY", "MAX_PERCENTAGE_EMPTY",],
			},
		},);
		expect(missing.message,).toContain("ENTIRE_COLUMN_NOT_EMPTY",);
		const wrongEnum = validationError(() =>
			validateDataQualityRule({
				type: "ColumnNotEmptyRule",
				columns: ["name",],
				thresholdType: "ENTIRE_COLUMN",
			},),
		);
		expect(wrongEnum.code,).toBe("invalid_enum",);
		expect(wrongEnum.details,).toMatchObject({ field: "thresholdType", value: "ENTIRE_COLUMN", },);
		expect(
			validationError(() =>
				validateDataQualityRule({
					type: "ColumnUniqueValuesRule",
					columns: ["id",],
					thresholdType: "UNIQUE",
				},),
			).details?.allowed,
		).toEqual(["ENTIRE_COLUMN", "MIN_COUNT", "MIN_PERCENTAGE",],);
		expect(
			validationError(() =>
				validateDataQualityRule({ type: "ValuesInSetRule", columns: ["region",], values: ["N",], },),
			).message,
		).toContain("valueSet",);
		expect(
			validationError(() => validateDataQualityRule({ type: "DriftRecordCountRule", },),).details
				?.missing,
		).toEqual(["driftParams",],);
		expect(
			validationError(() =>
				validateDataQualityRule({ type: "RecordCountInRangeRule", computeOnBuildMode: "ALWAYS", },),
			).details?.field,
		).toBe("computeOnBuildMode",);
	});

	it("checks a patch without the stored rule against every type's enum values", () => {
		expect(() => validateDataQualityRulePatch({ thresholdType: "ENTIRE_COLUMN", },),).not.toThrow();
		expect(() => validateDataQualityRulePatch({ enabled: false, },),).not.toThrow();
		expect(
			validationError(() => validateDataQualityRulePatch({ thresholdType: "NOT_EMPTY", },),).code,
		).toBe(
			"invalid_enum",
		);
		expect(
			validationError(() =>
				validateDataQualityRulePatch({ type: "ColumnNotEmptyRule", thresholdType: "ENTIRE_COLUMN", },),
			).details?.type,
		).toBe("ColumnNotEmptyRule",);
		expect(
			validationError(() => validateDataQualityRulePatch({ type: "ColumnValuesInSetRule", },),).code,
		)
			.toBe("invalid_enum",);
	});
});

describe("DataQualityResource rule writes", () => {
	it("refuses an invalid rule before any request", async () => {
		const requests: string[] = [];
		const store = canonicalRuleStore(requests,);
		await withServer(store.handler, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			for (
				const config of [
					{ type: "ColumnValuesUniqueRule", columns: ["id",], },
					{ type: "ColumnNotEmptyRule", columns: ["name",], },
					{ type: "ColumnNotEmptyRule", columns: ["name",], thresholdType: "ENTIRE_COLUMN", },
				]
			) {
				await expect(resource.createRule("orders", { config, },),).rejects.toBeInstanceOf(
					ClientValidationError,
				);
			}
		},);
		expect(requests,).toEqual([],);
	});

	it("returns the stored rule after update, not the merged request body", async () => {
		const requests: string[] = [];
		const store = canonicalRuleStore(requests,);
		store.rules.push({
			id: "r1",
			type: "ColumnNotEmptyRule",
			columns: ["name",],
			thresholdType: "MAX_COUNT_EMPTY",
			displayName: "Name filled",
		},);
		await withServer(store.handler, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			const updated = await resource.updateRule("orders", "r1", {
				data: { thresholdType: "ENTIRE_COLUMN_NOT_EMPTY", bogus: 1, },
			},);
			expect(updated,).not.toHaveProperty("bogus",);
			expect(updated,).toEqual(await resource.getRule("orders", "r1",),);
			expect(updated,).toMatchObject({
				thresholdType: "ENTIRE_COLUMN_NOT_EMPTY",
				computeOnBuildMode: "PARTITION",
			},);
		},);
		expect(requests.filter((request,) => request.startsWith("PUT",),),).toHaveLength(1,);
	});

	it("refuses an update whose merged rule is invalid without sending the PUT", async () => {
		const requests: string[] = [];
		const store = canonicalRuleStore(requests,);
		store.rules.push({
			id: "r1",
			type: "ColumnUniqueValuesRule",
			columns: ["id",],
			thresholdType: "ENTIRE_COLUMN",
		},);
		await withServer(store.handler, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			await expect(
				resource.updateRule("orders", "r1", { data: { thresholdType: "ENTIRE_COLUMN_NOT_EMPTY", }, },),
			).rejects.toBeInstanceOf(ClientValidationError,);
		},);
		expect(requests,).toEqual([`GET ${RULES_PATH}`,],);
	});

	it("reads back the server-derived id a create response omits", async () => {
		const requests: string[] = [];
		const store = canonicalRuleStore(requests,);
		await withServer(store.handler, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			const created = await resource.createRule("orders", {
				config: {
					type: "numericRange",
					metricId: "records:COUNT_RECORDS",
					minimum: 1,
					minimumEnabled: true,
				},
			},);
			expect(created.id,).toBe("Metric in range of records:COUNT_RECORDS",);
			expect(created,).toEqual(await resource.getRule("orders", created.id,),);
		},);
	});

	it("turns DSS's legacy-type deserialization error into a list-rule-types hint", async () => {
		const store = canonicalRuleStore([],);
		await withServer(store.handler, async (url,) => {
			const resource = new DataQualityResource(createClient(url,),);
			const error = await resource.createRule("orders", {
				config: { type: "custom_missing_plugin", },
			},)
				.catch((caught: unknown,) => caught,);
			expect(error,).toBeInstanceOf(DataikuError,);
			if (!(error instanceof DataikuError)) throw error;
			expect(error.status,).toBe(400,);
			expect(error.retryHint,).toContain("dss data-quality list-rule-types",);
		},);
	});
});
