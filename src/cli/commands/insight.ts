import {
	CHART_INSIGHT_PARAMS_EXAMPLE,
	validateChartInsightPrototype,
} from "../../resources/insights.js";
import { deepMerge, } from "../../utils/deep-merge.js";
import {
	base64PayloadInput,
	json,
	jsonInput,
	parseBooleanOption,
	rejectEmptyFlagValues,
} from "../coerce.js";
import { executionMode, } from "../flags.js";
import { readIfExists, skipResult, } from "../output.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";

/** A complete `--data` prototype for a grouped-columns chart insight (verified on DSS 15). */
const CHART_INSIGHT_EXAMPLE = {
	name: "Amount by region",
	type: "chart",
	listed: true,
	params: CHART_INSIGHT_PARAMS_EXAMPLE,
};

export const insightCommands: Record<string, CommandMeta> = withUsage("insight", {
	list: {
		handler: (c, _a, f,) => c.insights.list(f["project-key"] as string | undefined,),
		description: "List project insights.",
		examples: ["dss insight list",],
	},
	get: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("insight", "get",),);
			return c.insights.get(a[0], f["project-key"] as string | undefined,);
		},
		description:
			"Get insight definition. Use its id and type as a dashboard tile's insightId and insightType.",
		examples: ["dss insight get INSIGHT_ID --project-key ANALYTICS --fields id,type,params",],
	},
	create: {
		handler: async (c, _a, f,) => {
			const data = jsonInput(f,);
			const name = f["name"] as string | undefined;
			const type = f["type"] as string | undefined;
			const params = json(f["params"],);
			const listed = parseBooleanOption(f["listed"], "--listed",);
			const contentType = f["content-type"] as string | undefined;
			const payload = base64PayloadInput(f,);
			if (!data && (!name || !type)) {
				throw new UsageError(
					`--data or both --name and --type are required. Usage: ${commandUsage("insight", "create",)}`,
				);
			}
			const prototype: Record<string, unknown> = { ...data, };
			if (name !== undefined) prototype.name = name;
			if (type !== undefined) prototype.type = type;
			if (listed !== undefined) prototype.listed = listed;
			if (params !== undefined) prototype.params = params;
			validateChartInsightPrototype(prototype,);
			const pk = f["project-key"] as string | undefined;
			if (f["if-not-exists"] === true || executionMode(f,).dryRun) {
				const existing = name
					? (await c.insights.list(pk,)).find((insight,) => insight.name === name,)
					: undefined;
				if (existing && f["if-not-exists"] === true && !executionMode(f,).dryRun) {
					return skipResult("insight", existing.id, "exists", { current: existing, },);
				}
				if (f["if-not-exists"] === true && !name && !executionMode(f,).dryRun) {
					throw new UsageError("--if-not-exists requires --name for insight create.",);
				}
				if (executionMode(f,).dryRun) {
					return {
						dryRun: true,
						action: "create",
						resource: "insight",
						name,
						payload: prototype,
						contentType,
						content: payload,
						...(existing ? { current: existing, } : {}),
					};
				}
			}
			const created = await c.insights.create({
				data,
				name,
				type,
				listed,
				params,
				contentType,
				payload,
				projectKey: pk,
			},);
			return { created: created.id, resource: "insight", ...created, };
		},
		description:
			"Create an insight from a raw prototype or minimal name/type fields. Static-file bytes come from --content (UTF-8 text) or --file (raw bytes) with --content-type; the CLI base64-encodes them once, as DSS requires. A chart needs params.datasetSmartName and params.def.type (e.g. grouped_columns, pie): see examplePayload.",
		examples: [
			"dss insight create --name 'Orders table' --type dataset_table --params '{\"datasetSmartName\":\"orders\"}' --listed=true --project-key ANALYTICS --dry-run",
			"dss insight create --data-file insight-prototype.json --dry-run",
			"dss insight create --data-file chart-insight.json --project-key ANALYTICS",
		],
		examplePayload: CHART_INSIGHT_EXAMPLE,
	},
	update: {
		validate: (_a, f,) => rejectEmptyFlagValues(f, ["name", "content-type",],),
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				1,
				commandUsage("insight", "update",),
			);
			const data = jsonInput(f,);
			const name = f["name"] as string | undefined;
			const params = json(f["params"],);
			const listed = parseBooleanOption(f["listed"], "--listed",);
			const contentType = f["content-type"] as string | undefined;
			const payload = base64PayloadInput(f,);
			if (
				!data && name === undefined && params === undefined && listed === undefined
				&& contentType === undefined && payload === undefined
			) {
				throw new UsageError(
					"--name, --listed, --params, --content, --file, --data, --data-file, or --stdin is required.",
				);
			}
			if (executionMode(f,).dryRun) {
				const current = await c.insights.get(a[0], f["project-key"] as string | undefined,);
				const next = deepMerge(current, data ?? {},);
				if (name !== undefined) next.name = name;
				if (listed !== undefined) next.listed = listed;
				if (params !== undefined) {
					const currentParams = next.params;
					next.params =
						currentParams && typeof currentParams === "object" && !Array.isArray(currentParams,)
							? deepMerge(currentParams as Record<string, unknown>, params,)
							: params;
				}
				return {
					dryRun: true,
					action: "update",
					resource: "insight",
					id: a[0],
					current,
					next,
					contentType,
					payload,
				};
			}
			return c.insights.update(a[0], {
				data,
				name,
				listed,
				params,
				contentType,
				payload,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description:
			"Update an insight using GET-before-POST merge semantics. Static-file bytes come from --content (UTF-8 text) or --file (raw bytes) with --content-type; the CLI base64-encodes them once, as DSS requires.",
		examples: ["dss insight update INSIGHT_ID --name 'Updated' --dry-run",],
	},
	delete: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("insight", "delete",),);
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun || f["if-exists"] === true) {
				const current = await readIfExists(() => c.insights.get(a[0], pk,),);
				if (!current) return skipResult("insight", a[0], "missing",);
				if (executionMode(f,).dryRun) {
					return { dryRun: true, action: "delete", resource: "insight", id: a[0], current, };
				}
			}
			await c.insights.delete(a[0], pk,);
			return { deleted: a[0], resource: "insight", };
		},
		description: "Delete an insight.",
		examples: ["dss insight delete INSIGHT_ID --dry-run",],
	},
},);
