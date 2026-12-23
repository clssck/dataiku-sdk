import { describe, expect, it } from "bun:test";
import { cliEnv, dss, dssFailure, readBody, sendJson, withCliServer } from "./_harness.js";

const RULES_PATH = "/public/api/projects/TEST/datasets/orders/data-quality/rules";

describe("data-quality rule validation in the CLI", () => {
	it("refuses an unknown type or a bad thresholdType for create-rule live, --dry-run, and --plan without a request", async () => {
		const seen: string[] = [];
		await withCliServer(
			(req, res) => {
				seen.push(`${req.method ?? ""} ${req.url ?? ""}`);
				sendJson(res, { checks: [] });
			},
			async (url) => {
				const env = cliEnv(url);
				const cases = [
					{ rule: '{"type":"ColumnValuesUniqueRule","columns":["id"]}', code: "invalid_enum" },
					{ rule: '{"type":"ColumnNotEmptyRule","columns":["name"]}', code: "validation_failed" },
					{
						rule: '{"type":"ColumnNotEmptyRule","columns":["name"],"thresholdType":"ENTIRE_COLUMN"}',
						code: "invalid_enum",
					},
				];
				for (const { rule, code } of cases) {
					for (const mode of [[], ["--dry-run"], ["--plan"]]) {
						const args = ["data-quality", "create-rule", "orders", "--data", rule, ...mode];
						const failed = await dssFailure(args, { env });
						expect(failed.code, args.join(" ")).toBe(1);
						expect(JSON.parse(failed.stdout).code, args.join(" ")).toBe(code);
					}
				}
			},
		);
		expect(seen).toEqual([]);
	}, 60_000);

	it("refuses a bad thresholdType in an update-rule --plan and accepts a valid one", async () => {
		const env = cliEnv("http://127.0.0.1:9");
		const failed = await dssFailure(
			[
				"data-quality",
				"update-rule",
				"orders",
				"r1",
				"--data",
				'{"thresholdType":"NOT_EMPTY"}',
				"--plan",
			],
			{ env },
		);
		expect(JSON.parse(failed.stdout)).toMatchObject({ code: "invalid_enum" });
		const plan = JSON.parse(
			(
				await dss(
					[
						"data-quality",
						"update-rule",
						"orders",
						"r1",
						"--data",
						'{"thresholdType":"ENTIRE_COLUMN_NOT_EMPTY"}',
						"--plan",
					],
					{ env },
				)
			).stdout,
		) as Record<string, unknown>;
		expect(plan).toMatchObject({ payload: { thresholdType: "ENTIRE_COLUMN_NOT_EMPTY" } });
	});

	it("update-rule prints the rule as DSS stored it, equal to a fresh get-rule", async () => {
		let stored: Record<string, unknown> = {
			id: "r1",
			type: "ColumnUniqueValuesRule",
			columns: ["id"],
			displayName: "Unique ids",
		};
		await withCliServer(
			async (req, res) => {
				const path = new URL(req.url ?? "/", "http://localhost").pathname;
				if (req.method === "GET" && path === RULES_PATH) {
					sendJson(res, { checks: [stored] });
					return;
				}
				if (req.method === "PUT" && path === `${RULES_PATH}/r1`) {
					// DSS discards unknown fields and fills defaults; the PUT answers an empty body.
					const { bogus: _bogus, ...kept } = JSON.parse(await readBody(req)) as Record<
						string,
						unknown
					>;
					stored = { minimum: 0, minimumEnabled: false, ...kept };
					res.statusCode = 200;
					res.end();
					return;
				}
				res.statusCode = 404;
				res.end(`unexpected ${req.method ?? ""} ${path}`);
			},
			async (url) => {
				const env = cliEnv(url);
				const updated = JSON.parse(
					(
						await dss(
							[
								"data-quality",
								"update-rule",
								"orders",
								"r1",
								"--data",
								'{"thresholdType":"ENTIRE_COLUMN","bogus":true}',
							],
							{ env },
						)
					).stdout,
				) as Record<string, unknown>;
				const fresh = JSON.parse(
					(await dss(["data-quality", "get-rule", "orders", "r1"], { env })).stdout,
				);
				expect(updated).toEqual(fresh);
				expect(updated).not.toHaveProperty("bogus");
				expect(updated).toMatchObject({ thresholdType: "ENTIRE_COLUMN", minimumEnabled: false });
			},
		);
	});

	it("list-rule-types works without credentials and documents the required thresholdType", async () => {
		const env = { ...process.env, DATAIKU_DISABLE_ENV: "1", DATAIKU_URL: "", DATAIKU_API_KEY: "" };
		const catalog = JSON.parse(
			(await dss(["data-quality", "list-rule-types"], { env })).stdout,
		) as {
			ruleTypes: Array<{ type: string; required: string[]; enums: Record<string, string[]> }>;
		};
		const notEmpty = catalog.ruleTypes.find((spec) => spec.type === "ColumnNotEmptyRule");
		expect(notEmpty).toMatchObject({
			required: ["columns", "thresholdType"],
			enums: {
				thresholdType: ["ENTIRE_COLUMN_NOT_EMPTY", "MAX_COUNT_EMPTY", "MAX_PERCENTAGE_EMPTY"],
			},
		});
		const one = JSON.parse(
			(await dss(["data-quality", "list-rule-types", "--type", "ColumnUniqueValuesRule"], { env }))
				.stdout,
		);
		expect(one).toMatchObject({
			type: "ColumnUniqueValuesRule",
			example: { thresholdType: "ENTIRE_COLUMN" },
		});
		const unknown = await dssFailure(
			["data-quality", "list-rule-types", "--type", "ColumnValuesInSetRule"],
			{
				env,
			},
		);
		expect(JSON.parse(unknown.stdout)).toMatchObject({
			code: "invalid_enum",
			details: { suggestions: expect.arrayContaining(["ValuesInSetRule"]) },
		});
	});
});
