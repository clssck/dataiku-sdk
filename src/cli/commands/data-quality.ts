import {
	DATA_QUALITY_COMMON_ENUMS,
	DATA_QUALITY_CUSTOM_RULE_TYPE_PREFIX,
	DATA_QUALITY_RULE_TYPES,
	dataQualityRuleTypeSpec,
	validateDataQualityRule,
	validateDataQualityRulePatch,
} from "../../resources/data-quality-rule-types.js";
import { deepMerge, } from "../../utils/deep-merge.js";
import { num, parseBooleanOption, requiredJsonInput, splitCsvFlag, } from "../coerce.js";
import { executionMode, } from "../flags.js";
import { encodedProjectEndpoint, readIfExists, skipResult, } from "../output.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";
/**
 * A data quality result counts as passing only when it actually carries a
 * verdict and every verdict it carries reports OK. A result with no outcome
 * and no status has proven nothing, and a result whose fields disagree
 * (outcome ERROR alongside status OK) is a failure — never a pass.
 */
function resultReportsOk(result: { outcome?: string; status?: string; },): boolean {
	const verdicts = [result.outcome, result.status,]
		.filter((value,): value is string => typeof value === "string" && value.trim().length > 0,)
		.map((value,) => value.trim().toUpperCase(),);
	return verdicts.length > 0 && verdicts.every((value,) => value === "OK",);
}

/** Offline catalog of DSS 15 rule types: all of them, or one with `--type`. */
async function listRuleTypes(
	_args: string[],
	flags: Record<string, string | boolean>,
): Promise<unknown> {
	const type = flags["type"];
	if (typeof type === "string") {
		const spec = dataQualityRuleTypeSpec(type,);
		if (spec) return spec;
		// Same unknown-type error (with suggestions) as create-rule.
		validateDataQualityRule({ type, },);
		throw new UsageError(
			`"${type}" is a plugin rule type; its fields are defined by the plugin, not by DSS.`,
			"invalid_flag_value",
		);
	}
	return {
		ruleTypes: DATA_QUALITY_RULE_TYPES,
		commonEnums: DATA_QUALITY_COMMON_ENUMS,
		pluginRuleTypes:
			`${DATA_QUALITY_CUSTOM_RULE_TYPE_PREFIX}<id>: plugin rules, fields defined by the plugin`,
	};
}

export const dataQualityCommands: Record<string, CommandMeta> = withUsage("data-quality", {
	"list-rule-types": {
		handler: (_c, a, f,) => listRuleTypes(a, f,),
		localHandler: listRuleTypes,
		description:
			"List DSS data quality rule types offline (never contacts DSS): each type's label, category, required fields, enum fields with accepted values, notes, and an example rule body for create-rule. --type TYPE returns one type.",
		examples: [
			"dss data-quality list-rule-types",
			"dss data-quality list-rule-types --type ColumnNotEmptyRule",
		],
	},
	rules: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "rules",),);
			return c.dataQuality.listRules(a[0], f["project-key"] as string | undefined,);
		},
		description: "List data quality rules for a dataset.",
		examples: ["dss data-quality rules orders",],
	},
	"get-rule": {
		handler: (c, a, f,) => {
			requireArgs(a, 2, commandUsage("data-quality", "get-rule",),);
			return c.dataQuality.getRule(a[0], a[1], f["project-key"] as string | undefined,);
		},
		description: "Get one data quality rule by id.",
		examples: ["dss data-quality get-rule orders RULE_ID",],
	},
	status: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "status",),);
			return c.dataQuality.status(a[0], f["project-key"] as string | undefined,);
		},
		description: "Get the aggregate data quality status for a dataset.",
		examples: ["dss data-quality status orders",],
	},
	"current-status": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "current-status",),);
			return c.dataQuality.currentStatus(a[0], f["project-key"] as string | undefined,);
		},
		description:
			"Get the current data quality status of a dataset (the bare DSS status string; the worst last-computed partition for a partitioned dataset). DSS answers 404 when no status has been computed. `status` keeps the per-partition summary.",
		examples: ["dss data-quality current-status orders",],
	},
	"instance-status": {
		handler: (c,) => c.dataQuality.instanceStatus(),
		description:
			"Data quality status of every monitored project you can read, keyed by project key (ok/warning/error/empty rule counts, last run).",
		examples: ["dss data-quality instance-status",],
	},
	"partitions-status": {
		handler: (c, a, f,) =>
			c.dataQuality.partitionsStatus(a[0], {
				projectKey: f["project-key"] as string | undefined,
				partitions: splitCsvFlag(f["partitions"],),
			},),
		description:
			"Last data quality outcome for specific partitions of a dataset (--partitions P1,P2); a non-partitioned dataset needs none.",
		examples: ["dss data-quality partitions-status orders --partitions 2026-01,2026-02",],
	},
	"delete-history": {
		handler: async (c, a, f,) => {
			const partition = (f["partition"] as string | undefined) ?? "NP";
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "delete-history",
					resource: "data-quality",
					dataset: a[0],
					partition,
				};
			}
			await c.dataQuality.deleteHistory(a[0], { projectKey: pk, partition, },);
			return { deleted: "history", resource: "data-quality", dataset: a[0], partition, };
		},
		description:
			"Delete data quality rule history of a dataset partition (--partition, default NP; ALL for every partition).",
		examples: ["dss data-quality delete-history orders --partition ALL --dry-run",],
	},
	"create-rule": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "create-rule",),);
			const config = requiredJsonInput(f, "--data, --data-file, or --stdin is required.",);
			validateDataQualityRule(config,);
			const pk = f["project-key"] as string | undefined;
			const identity = typeof config.id === "string"
				? config.id
				: typeof config.displayName === "string"
				? config.displayName
				: undefined;
			if (f["if-not-exists"] === true || executionMode(f,).dryRun) {
				const existing = identity
					? (await c.dataQuality.listRules(a[0], pk,)).find((rule,) =>
						rule.id === identity || rule.displayName === identity,
					)
					: undefined;
				if (existing && f["if-not-exists"] === true && !executionMode(f,).dryRun) {
					return skipResult("data-quality", identity ?? existing.id, "exists", {
						dataset: a[0],
						current: existing,
					},);
				}
				if (f["if-not-exists"] === true && !identity && !executionMode(f,).dryRun) {
					throw new UsageError("--if-not-exists requires rule id or displayName in the rule JSON.",);
				}
				if (executionMode(f,).dryRun) {
					return {
						dryRun: true,
						action: "create-rule",
						resource: "data-quality",
						dataset: a[0],
						payload: config,
						...(existing ? { current: existing, } : {}),
					};
				}
			}
			const created = await c.dataQuality.createRule(a[0], {
				config,
				projectKey: pk,
			},);
			return {
				created: created.id ?? identity ?? "rule",
				dataset: a[0],
				resource: "data-quality",
				...created,
			};
		},
		description:
			"Create a data quality rule from rule JSON and return the rule as DSS stored it. The type, its required fields, and enum values (e.g. thresholdType) are validated before any request; `dss data-quality list-rule-types` lists types, required fields, and examples.",
		examples: [
			'dss data-quality create-rule orders --data \'{"type":"RecordCountInRangeRule","softMinimum":1,"softMinimumEnabled":true,"displayName":"Has rows"}\' --dry-run',
			'dss data-quality create-rule orders --data \'{"type":"ColumnNotEmptyRule","columns":["customer_id"],"thresholdType":"ENTIRE_COLUMN_NOT_EMPTY"}\'',
		],
	},
	"update-rule": {
		handler: async (c, a, f,) => {
			requireArgs(a, 2, commandUsage("data-quality", "update-rule",),);
			const data = requiredJsonInput(f, "--data, --data-file, or --stdin is required.",);
			validateDataQualityRulePatch(data,);
			if (executionMode(f,).dryRun) {
				const current = await c.dataQuality.getRule(
					a[0],
					a[1],
					f["project-key"] as string | undefined,
				);
				const next = deepMerge(current, data,);
				validateDataQualityRule(next,);
				return {
					dryRun: true,
					action: "update-rule",
					resource: "data-quality",
					dataset: a[0],
					ruleId: a[1],
					current,
					next,
				};
			}
			return c.dataQuality.updateRule(a[0], a[1], {
				data,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description:
			"Update a data quality rule via GET-before-PUT merge, then return the rule as DSS stored it (DSS drops fields and enum values it does not know). The merged rule is validated like create-rule before the PUT.",
		examples: [
			"dss data-quality update-rule orders RULE_ID --data '{\"enabled\":false}' --dry-run",
		],
	},
	"delete-rule": {
		handler: async (c, a, f,) => {
			requireArgs(a, 2, commandUsage("data-quality", "delete-rule",),);
			const pk = f["project-key"] as string | undefined;
			if (executionMode(f,).dryRun || f["if-exists"] === true) {
				const current = await readIfExists(() => c.dataQuality.getRule(a[0], a[1], pk,),);
				if (!current) return skipResult("data-quality", a[1], "missing", { dataset: a[0], },);
				if (executionMode(f,).dryRun) {
					return {
						dryRun: true,
						action: "delete-rule",
						resource: "data-quality",
						dataset: a[0],
						ruleId: a[1],
						current,
					};
				}
			}
			await c.dataQuality.deleteRule(a[0], a[1], pk,);
			return { deleted: a[1], dataset: a[0], resource: "data-quality", };
		},
		description: "Delete a data quality rule.",
		examples: ["dss data-quality delete-rule orders RULE_ID --dry-run",],
	},
	"status-by-partition": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "status-by-partition",),);
			return c.dataQuality.statusByPartition(a[0], {
				includeAllPartitions: f["include-all-partitions"] === true,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Get data quality status by dataset partition.",
		examples: ["dss data-quality status-by-partition orders --include-all-partitions",],
	},
	"last-results": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "last-results",),);
			return c.dataQuality.lastResults(a[0], {
				partition: f["partition"] as string | undefined,
				ruleId: f["rule-id"] as string | undefined,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Get latest data quality rule results for a dataset.",
		examples: ["dss data-quality last-results orders",],
	},
	"assert-results": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "assert-results",),);
			const ruleId = f["rule-id"] as string | undefined;
			const pk = f["project-key"] as string | undefined;
			const results = await c.dataQuality.lastResults(a[0], { ruleId, projectKey: pk, },);
			const selected = results.filter((result,) =>
				ruleId === undefined || result.id === ruleId || result.ruleId === ruleId,
			);
			const failed = selected
				.filter((result,) => !resultReportsOk(result,),)
				.map((result,) => ({
					ruleId: result.id ?? result.ruleId ?? result.name ?? null,
					outcome: result.outcome ?? null,
					status: result.status ?? null,
				}),);
			return {
				satisfied: selected.length > 0 && failed.length === 0,
				dataset: a[0],
				...(ruleId !== undefined ? { ruleId, } : {}),
				checked: selected.length,
				failed,
				...(selected.length === 0 ? { reason: "no_results", } : {}),
			};
		},
		description:
			"Assert the latest data quality results: at least one selected rule must exist and every selected result must report OK. Returns { satisfied, checked, failed } with failed rule ids/outcomes only; a failed assertion exits 4 with assertion_failed.",
		examples: [
			"dss data-quality assert-results orders",
			"dss data-quality assert-results orders --rule-id RULE_ID",
		],
	},
	history: {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "history",),);
			return c.dataQuality.history(a[0], {
				minTimestamp: num(f["min-timestamp"], "--min-timestamp",),
				maxTimestamp: num(f["max-timestamp"], "--max-timestamp",),
				resultsPerPage: num(f["results-per-page"], "--results-per-page",),
				page: num(f["page"], "--page",),
				ruleId: f["rule-id"] as string | undefined,
				projectKey: f["project-key"] as string | undefined,
			},);
		},
		description: "Get data quality rule execution history.",
		examples: ["dss data-quality history orders --results-per-page 100",],
	},
	"project-status": {
		handler: (c, _a, f,) =>
			c.dataQuality.projectStatus({
				onlyMonitored: parseBooleanOption(f["only-monitored"], "--only-monitored",),
				projectKey: f["project-key"] as string | undefined,
			},),
		description: "Get project-level data quality status by dataset.",
		examples: ["dss data-quality project-status --only-monitored false",],
	},
	"project-timeline": {
		handler: (c, _a, f,) =>
			c.dataQuality.projectTimeline({
				minTimestamp: num(f["min-timestamp"], "--min-timestamp",),
				maxTimestamp: num(f["max-timestamp"], "--max-timestamp",),
				projectKey: f["project-key"] as string | undefined,
			},),
		description: "Get project-level data quality timeline aggregates.",
		examples: ["dss data-quality project-timeline --min-timestamp 1714521600000",],
	},
	compute: {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("data-quality", "compute",),);
			const pk = f["project-key"] as string | undefined;
			const options = {
				partition: f["partition"] as string | undefined,
				pollIntervalMs: num(f["poll-interval"], "--poll-interval",),
				ruleId: f["rule-id"] as string | undefined,
				projectKey: pk,
				timeoutMs: num(f["timeout"], "--timeout",),
			};
			if (executionMode(f,).dryRun) {
				const params = new URLSearchParams();
				params.set("partition", options.partition?.trim() ? options.partition : "NP",);
				if (options.ruleId !== undefined) params.set("ruleId", options.ruleId,);
				return {
					dryRun: true,
					action: "compute",
					resource: "data-quality",
					dataset: a[0],
					...options,
					endpoint: encodedProjectEndpoint(
						c,
						pk,
						`/datasets/${
							encodeURIComponent(a[0],)
						}/data-quality/actions/compute-rules?${params.toString()}`,
					),
					method: "POST",
				};
			}
			if (f["wait"] === true) return c.dataQuality.computeRulesAndWait(a[0], options,);
			return c.dataQuality.computeRules(a[0], options,);
		},
		description:
			"Start data quality rule computation, optionally waiting on the returned DSS future.",
		examples: [
			"dss data-quality compute orders --dry-run",
			"dss data-quality compute orders --wait",
		],
	},
},);
