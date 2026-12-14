import type { DataikuClient, } from "../../client.js";
import { requirePathSegment, } from "../../resources/base.js";
import {
	type ComparisonDefinition,
	comparisonUpdateBody,
	evaluationComparisonCreateBody,
	modelComparisonCreateBody,
} from "../../resources/comparisons.js";
import {
	rejectEmptyFlagValues,
	requiredJsonInput,
	requiredStringFlag,
	splitCsvFlag,
} from "../coerce.js";
import { executionMode, } from "../flags.js";
import { encodedProjectEndpointForPlan, planResult, readIfExists, skipResult, } from "../output.js";
import { commandUsage, } from "../syntax.js";
import type { CommandDefinition, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";

export type ComparisonResource = "model-comparison" | "evaluation-comparison";

const PLAN_FAILURE_CODES = { usage: 1, error: 2, transient: 3, };

const SEGMENT: Record<ComparisonResource, string> = {
	"model-comparison": "modelcomparisons",
	"evaluation-comparison": "evaluationcomparisons",
};

/** `--compared A,B` as full ids, or undefined when the flag is absent; an empty list is an error. */
function comparedFromFlags(
	flags: Record<string, string | boolean>,
	usage: string,
): string[] | undefined {
	if (flags["compared"] === undefined) return undefined;
	const ids = typeof flags["compared"] === "string" ? splitCsvFlag(flags["compared"],) : [];
	if (ids.length === 0) {
		throw new UsageError(
			`--compared must list at least one full model or evaluation id. Usage: ${usage}`,
			"invalid_flag_value",
		);
	}
	return ids;
}

/** The single type value of `--prediction-type` / `--model-task-type`: one type, never a list. */
function singleTypeFlag(
	flags: Record<string, string | boolean>,
	name: string,
	usage: string,
): string {
	const value = requiredStringFlag(flags, name, usage,);
	if (value.includes(",",)) {
		throw new UsageError(
			`--${name} takes exactly one type, got ${JSON.stringify(value,)}. Usage: ${usage}`,
			"invalid_flag_value",
		);
	}
	return value;
}

/** `--model-task-type A,B` list filter, or undefined when absent; an empty list is an error. */
function modelTaskTypeFilter(
	flags: Record<string, string | boolean>,
	usage: string,
): string[] | undefined {
	if (flags["model-task-type"] === undefined) return undefined;
	const types = typeof flags["model-task-type"] === "string"
		? splitCsvFlag(flags["model-task-type"],)
		: [];
	if (types.length === 0) {
		throw new UsageError(
			`--model-task-type must list at least one type. Usage: ${usage}`,
			"invalid_flag_value",
		);
	}
	return types;
}

function projectKeyOf(client: DataikuClient, flags: Record<string, string | boolean>,): string {
	return client.resolveProjectKey(flags["project-key"] as string | undefined,);
}

function itemEndpoint(resource: ComparisonResource, projectKey: string, id: string,): string {
	return encodedProjectEndpointForPlan(
		requirePathSegment(projectKey, "projectKey",),
		`/${SEGMENT[resource]}/${encodeURIComponent(requirePathSegment(id, "comparisonId",),)}`,
	);
}

interface ComparisonCreateInput {
	displayName: string;
	/** `predictionType` (model comparison) or `modelTaskType` (evaluation comparison). */
	type: string;
	comparedModels?: string[];
}

function createInputFromFlags(
	resource: ComparisonResource,
	flags: Record<string, string | boolean>,
): ComparisonCreateInput {
	const usage = commandUsage(resource, "create",);
	rejectEmptyFlagValues(flags, ["compared",],);
	return {
		displayName: requiredStringFlag(flags, "name", usage,),
		type: singleTypeFlag(
			flags,
			resource === "model-comparison" ? "prediction-type" : "model-task-type",
			usage,
		),
		comparedModels: comparedFromFlags(flags, usage,),
	};
}

export interface ComparisonPlanShape {
	endpoint: string;
	identifiers?: Record<string, unknown>;
	method: string;
	payload?: unknown;
}

/**
 * Offline request shape of a comparison write, shared by `--plan` and
 * `--dry-run`: the exact route and body the command sends, no DSS access.
 */
export function comparisonPlanShape(
	resource: ComparisonResource,
	action: string,
	args: string[],
	flags: Record<string, string | boolean>,
	projectKey: string,
): ComparisonPlanShape {
	const usage = commandUsage(resource, action,);
	switch (action) {
		case "create": {
			const input = createInputFromFlags(resource, flags,);
			return {
				method: "POST",
				endpoint: encodedProjectEndpointForPlan(
					requirePathSegment(projectKey, "projectKey",),
					`/${SEGMENT[resource]}/`,
				),
				payload: resource === "model-comparison"
					? modelComparisonCreateBody(
						{
							displayName: input.displayName,
							predictionType: input.type,
							comparedModels: input.comparedModels,
						},
						projectKey,
					)
					: evaluationComparisonCreateBody(
						{
							displayName: input.displayName,
							modelTaskType: input.type,
							comparedModels: input.comparedModels,
						},
						projectKey,
					),
			};
		}
		case "update": {
			requireArgs(args, 1, usage,);
			const definition = requiredJsonInput(
				flags,
				`--data, --data-file, or --stdin is required (the full comparison definition). Usage: ${usage}`,
			);
			return {
				method: "PUT",
				endpoint: itemEndpoint(resource, projectKey, args[0],),
				identifiers: { id: args[0], },
				payload: comparisonUpdateBody(args[0], projectKey, definition,),
			};
		}
		case "delete":
			requireArgs(args, 1, usage,);
			return {
				method: "DELETE",
				endpoint: itemEndpoint(resource, projectKey, args[0],),
				identifiers: { id: args[0], },
			};
		default:
			throw new UsageError(`No plan shape for ${resource} ${action}.`,);
	}
}

function dryRunPlan(
	resource: ComparisonResource,
	action: string,
	shape: ComparisonPlanShape,
	idempotency: string,
): Record<string, unknown> {
	return planResult(resource, action, {
		...shape,
		asyncKind: "none",
		exitCodesOnFailure: PLAN_FAILURE_CODES,
		idempotency,
		plannedAndDryRun: true,
	},);
}

/** The five CRUD commands shared by `model-comparison` and `evaluation-comparison`. */
export function comparisonDefinitions(
	resource: ComparisonResource,
): Record<string, CommandDefinition> {
	const label = resource === "model-comparison" ? "model comparison" : "evaluation comparison";
	const isModel = resource === "model-comparison";
	const sdk = (c: DataikuClient,) => isModel ? c.modelComparisons : c.evaluationComparisons;
	const createExample = isModel
		? `dss model-comparison create --name "Churn candidates" --prediction-type BINARY_CLASSIFICATION --compared S-PROJECT-SMID-V1,S-PROJECT-SMID-V2 --project-key PROJECT`
		: `dss evaluation-comparison create --name "Weekly evaluations" --model-task-type BINARY_CLASSIFICATION --compared ME-PROJECT-STORE-EVAL1 --project-key PROJECT`;
	return {
		list: {
			handler: (c, _a, f,) => {
				const projectKey = f["project-key"] as string | undefined;
				if (isModel) return c.modelComparisons.list(projectKey,);
				return c.evaluationComparisons.list(
					projectKey,
					modelTaskTypeFilter(f, commandUsage(resource, "list",),),
				);
			},
			description: `${
				isModel
					? "List model comparisons in a project."
					: "List evaluation comparisons in a project; without --model-task-type DSS omits AGENT comparisons."
			} DSS stores model and evaluation comparisons together, so model-comparison list and evaluation-comparison list return the same records; tell them apart by the comparedModels[].refId prefix (S- saved-model versions, A- lab models, ME- model evaluations).`,
			examples: [
				`dss ${resource} list --project-key PROJECT`,
				...(isModel ? [] : [
					"dss evaluation-comparison list --model-task-type LLM,AGENT --project-key PROJECT",
				]),
			],
		},
		get: {
			handler: (c, a, f,) => {
				requireArgs(a, 1, commandUsage(resource, "get",),);
				return sdk(c,).get(a[0], f["project-key"] as string | undefined,);
			},
			description: `Get a ${label} definition, including its compared items.`,
			examples: [`dss ${resource} get COMPARISON_ID --project-key PROJECT`,],
		},
		create: {
			handler: async (c, a, f,) => {
				const projectKey = projectKeyOf(c, f,);
				const shape = comparisonPlanShape(resource, "create", a, f, projectKey,);
				if (executionMode(f,).dryRun) return dryRunPlan(resource, "create", shape, "none",);
				const input = createInputFromFlags(resource, f,);
				const created = await (isModel
					? c.modelComparisons.create({
						displayName: input.displayName,
						predictionType: input.type,
						comparedModels: input.comparedModels,
						projectKey,
					},)
					: c.evaluationComparisons.create({
						displayName: input.displayName,
						modelTaskType: input.type,
						comparedModels: input.comparedModels,
						projectKey,
					},));
				return { created: created.id, resource, ...created, };
			},
			description: `Create a ${label}. DSS generates the id; ${
				isModel
					? "--prediction-type is one of BINARY_CLASSIFICATION, REGRESSION, MULTICLASS, TIMESERIES_FORECAST, CAUSAL_BINARY_CLASSIFICATION, CAUSAL_REGRESSION."
					: "--model-task-type is one of BINARY_CLASSIFICATION, REGRESSION, MULTICLASS, TIMESERIES_FORECAST, CAUSAL_BINARY_CLASSIFICATION, CAUSAL_REGRESSION, LLM, AGENT."
			} --compared takes full ids, comma-separated or repeated.`,
			examples: [createExample, `${createExample} --dry-run`,],
		},
		update: {
			handler: async (c, a, f,) => {
				const projectKey = projectKeyOf(c, f,);
				const shape = comparisonPlanShape(resource, "update", a, f, projectKey,);
				if (executionMode(f,).dryRun) return dryRunPlan(resource, "update", shape, "none",);
				const result = await sdk(c,).update(
					a[0],
					shape.payload as ComparisonDefinition,
					projectKey,
				);
				return { updated: a[0], resource, ...result, };
			},
			description:
				`Replace a ${label} with a full definition (read it with get, edit it, send it back); the body id and projectKey are pinned to the route.`,
			examples: [
				`dss ${resource} update COMPARISON_ID --data-file comparison.json --project-key PROJECT`,
				`dss ${resource} update COMPARISON_ID --data-file comparison.json --dry-run --project-key PROJECT`,
			],
		},
		delete: {
			handler: async (c, a, f,) => {
				requireArgs(a, 1, commandUsage(resource, "delete",),);
				const projectKey = projectKeyOf(c, f,);
				if (executionMode(f,).dryRun || f["if-exists"] === true) {
					const current = await readIfExists(() => sdk(c,).get(a[0], projectKey,),);
					if (!current) return skipResult(resource, a[0], "missing",);
					if (executionMode(f,).dryRun) {
						return dryRunPlan(
							resource,
							"delete",
							comparisonPlanShape(resource, "delete", a, f, projectKey,),
							"if-exists",
						);
					}
				}
				await sdk(c,).delete(a[0], projectKey,);
				return { deleted: a[0], resource, };
			},
			description: `Delete a ${label}. The compared models and evaluations are not deleted.`,
			examples: [
				`dss ${resource} delete COMPARISON_ID --if-exists --project-key PROJECT`,
				`dss ${resource} delete COMPARISON_ID --dry-run --project-key PROJECT`,
			],
		},
	};
}
