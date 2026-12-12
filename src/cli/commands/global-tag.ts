import { ClientValidationError, } from "../../errors.js";
import {
	GLOBAL_TAG_CATEGORIES_PATH,
	globalTagCategoryCreatePayload,
	globalTagCategoryEndpoint,
	globalTagCategoryUpdatePayload,
	globalTagCreatePayload,
	type GlobalTagDeleteOptions,
	globalTagDeleteQuery,
	type GlobalTagDeletionMode,
	globalTagEndpoint,
	globalTagTagsEndpoint,
	globalTagUpdatePayload,
} from "../../resources/global-tags.js";
import { requiredJsonInput, } from "../coerce.js";
import { executionMode, } from "../flags.js";
import { planResult, readIfExists, skipResult, } from "../output.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, UsageError, } from "../usage.js";

const PLAN_FAILURE_CODES = { usage: 1, error: 2, transient: 3, };

/** Surface SDK identifier/body validation as the CLI usage error it is. */
function usageGuard<T,>(check: () => T,): T {
	try {
		return check();
	} catch (error) {
		if (error instanceof ClientValidationError) {
			throw new UsageError(error.message, error.code, error.hint, error.details,);
		}
		throw error;
	}
}

function bodyInput(
	flags: Record<string, string | boolean>,
	action: string,
	what: string,
): Record<string, unknown> {
	return requiredJsonInput(
		flags,
		`--data, --data-file, or --stdin is required (${what}). Usage: ${
			commandUsage("global-tag", action,)
		}`,
	);
}

function deleteOptions(
	flags: Record<string, string | boolean>,
): GlobalTagDeleteOptions | undefined {
	const mode = flags["deletion-mode"];
	const reassignTo = flags["reassign-to"];
	for (const [name, value,] of [["deletion-mode", mode,], ["reassign-to", reassignTo,],] as const) {
		if (value !== undefined && typeof value !== "string") {
			throw new UsageError(`--${name} requires a value.`, "invalid_flag_value",);
		}
	}
	if (mode === undefined && reassignTo === undefined) return undefined;
	return {
		...(mode !== undefined ? { deletionMode: mode as GlobalTagDeletionMode, } : {}),
		...(reassignTo !== undefined ? { reassignTo: reassignTo as string, } : {}),
	};
}

interface RequestShape {
	method: string;
	endpoint: string;
	identifiers: Record<string, unknown>;
	payload?: unknown;
}

function deleteIdentifiers(
	options: GlobalTagDeleteOptions | undefined,
): Record<string, unknown> {
	return {
		...(options?.deletionMode !== undefined ? { deletionMode: options.deletionMode, } : {}),
		...(options?.reassignTo !== undefined ? { reassignTo: options.reassignTo, } : {}),
	};
}

/**
 * The exact offline request of a mutating `global-tag` action, shared by
 * `--plan` (plans.ts) and `--dry-run`. Identifiers, body and delete options
 * are validated by the same SDK functions the live call uses, so a preview
 * never shows a request that apply would reject.
 */
export function globalTagPlanShape(
	action: string,
	args: string[],
	flags: Record<string, string | boolean>,
): RequestShape {
	return usageGuard(() => {
		switch (action) {
			case "create": {
				const payload = globalTagCategoryCreatePayload(
					bodyInput(flags, action, "category definition",),
				);
				return {
					method: "POST",
					endpoint: GLOBAL_TAG_CATEGORIES_PATH,
					identifiers: { categoryName: payload.name, },
					payload,
				};
			}
			case "update":
				return {
					method: "PUT",
					endpoint: globalTagCategoryEndpoint(args[0],),
					identifiers: { categoryName: args[0], },
					payload: globalTagCategoryUpdatePayload(bodyInput(flags, action, "category properties",),),
				};
			case "delete": {
				const options = deleteOptions(flags,);
				return {
					method: "DELETE",
					endpoint: `${globalTagCategoryEndpoint(args[0],)}${
						globalTagDeleteQuery(options, args[0], "category",)
					}`,
					identifiers: { categoryName: args[0], ...deleteIdentifiers(options,), },
				};
			}
			case "create-tag": {
				const payload = globalTagCreatePayload(bodyInput(flags, action, "tag definition",),);
				return {
					method: "POST",
					endpoint: globalTagTagsEndpoint(args[0],),
					identifiers: { categoryName: args[0], tagName: payload.name, },
					payload,
				};
			}
			case "update-tag":
				return {
					method: "PUT",
					endpoint: globalTagEndpoint(args[0], args[1],),
					identifiers: { categoryName: args[0], tagName: args[1], },
					payload: globalTagUpdatePayload(bodyInput(flags, action, "tag properties",),),
				};
			case "delete-tag": {
				const options = deleteOptions(flags,);
				return {
					method: "DELETE",
					endpoint: `${globalTagEndpoint(args[0], args[1],)}${
						globalTagDeleteQuery(options, args[1], "tag",)
					}`,
					identifiers: { categoryName: args[0], tagName: args[1], ...deleteIdentifiers(options,), },
				};
			}
			default:
				throw new UsageError(`global-tag ${action} has no mutation plan.`,);
		}
	},);
}

function dryRun(
	action: string,
	args: string[],
	flags: Record<string, string | boolean>,
	idempotency: "none" | "if-exists",
): Record<string, unknown> {
	return planResult("global-tag", action, {
		asyncKind: "none",
		...globalTagPlanShape(action, args, flags,),
		idempotency,
		exitCodesOnFailure: PLAN_FAILURE_CODES,
		plannedAndDryRun: true,
	},);
}

/** Identifier checks that run before credentials, plans, and dry-runs. */
function validateNames(
	a: string[],
	f: Record<string, string | boolean>,
	kind?: "category" | "tag",
) {
	usageGuard(() => {
		if (a.length > 1) globalTagEndpoint(a[0], a[1],);
		else globalTagCategoryEndpoint(a[0],);
		if (kind !== undefined) {
			globalTagDeleteQuery(deleteOptions(f,), kind === "tag" ? a[1] : a[0], kind,);
		}
	},);
}

const DELETE_NOTE =
	"--deletion-mode decides what happens to tagged objects: KEEP (DSS default) keeps the tag on them as a plain tag, REMOVE strips it, REASSIGN moves it to --reassign-to (required with REASSIGN, rejected otherwise).";

export const globalTagCommands: Record<string, CommandMeta> = withUsage("global-tag", {
	"list": {
		handler: (c,) => c.globalTags.listCategories(),
		description:
			"List the global tag categories of the instance with their tags and the object types they apply to (admin).",
		examples: ["dss global-tag list",],
	},
	"get": {
		handler: (c, a,) => {
			requireArgs(a, 1, commandUsage("global-tag", "get",),);
			return c.globalTags.getCategory(a[0],);
		},
		validate: (a, f,) => validateNames(a, f,),
		description: "Get one global tag category (admin).",
		examples: ["dss global-tag get department",],
	},
	"create": {
		handler: async (c, a, f,) => {
			if (executionMode(f,).dryRun) return dryRun("create", a, f, "none",);
			return c.globalTags.createCategory(
				bodyInput(f, "create", "category definition",) as Parameters<
					typeof c.globalTags.createCategory
				>[0],
			);
		},
		description:
			"Create a global tag category (admin). Body: {name, globalTags?: [{name, color?}], appliesTo?: [object types]}; omitted appliesTo applies to every object type.",
		examples: [
			`dss global-tag create --data '{"name":"department","globalTags":[{"name":"sales"}],"appliesTo":["PROJECT","DATASET"]}' --dry-run`,
		],
	},
	"update": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("global-tag", "update",),);
			if (executionMode(f,).dryRun) return dryRun("update", a, f, "none",);
			const result = await c.globalTags.updateCategory(
				a[0],
				bodyInput(f, "update", "category properties",),
			);
			return result ?? { updated: a[0], resource: "global-tag", kind: "category", };
		},
		validate: (a, f,) => validateNames(a, f,),
		description:
			"Update or rename (body name differs from the argument) a global tag category (admin). Supplied globalTags/appliesTo overwrite the existing values; omitted ones stay unchanged.",
		examples: [
			`dss global-tag update department --data '{"name":"business-unit","appliesTo":["PROJECT"]}' --dry-run`,
		],
	},
	"delete": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("global-tag", "delete",),);
			if (executionMode(f,).dryRun) return dryRun("delete", a, f, "if-exists",);
			const options = deleteOptions(f,);
			if (f["if-exists"] === true) {
				const current = await readIfExists(() => c.globalTags.getCategory(a[0],),);
				if (!current) return skipResult("global-tag", a[0], "missing", { kind: "category", },);
			}
			return c.globalTags.deleteCategory(a[0], options,);
		},
		validate: (a, f,) => validateNames(a, f, "category",),
		description: `Delete a global tag category (admin). Destructive. ${DELETE_NOTE}`,
		examples: [
			"dss global-tag delete department --dry-run",
			"dss global-tag delete department --deletion-mode REASSIGN --reassign-to business-unit --if-exists",
		],
	},
	"create-tag": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, commandUsage("global-tag", "create-tag",),);
			if (executionMode(f,).dryRun) return dryRun("create-tag", a, f, "none",);
			return c.globalTags.createTag(
				a[0],
				bodyInput(f, "create-tag", "tag definition",) as Parameters<
					typeof c.globalTags.createTag
				>[1],
			);
		},
		validate: (a, f,) => validateNames(a, f,),
		description:
			"Add a tag to a global tag category (admin). Body: {name, color?}; DSS assigns a random color when omitted.",
		examples: [
			`dss global-tag create-tag department --data '{"name":"engineering","color":"#0f6d82"}' --dry-run`,
		],
	},
	"get-tag": {
		handler: (c, a,) => {
			requireArgs(a, 2, commandUsage("global-tag", "get-tag",),);
			return c.globalTags.getTag(a[0], a[1],);
		},
		validate: (a, f,) => validateNames(a, f,),
		description: "Get one tag of a global tag category (admin).",
		examples: ["dss global-tag get-tag department engineering",],
	},
	"update-tag": {
		handler: async (c, a, f,) => {
			requireArgs(a, 2, commandUsage("global-tag", "update-tag",),);
			if (executionMode(f,).dryRun) return dryRun("update-tag", a, f, "none",);
			const result = await c.globalTags.updateTag(
				a[0],
				a[1],
				bodyInput(f, "update-tag", "tag properties",),
			);
			return result ?? {
				updated: a[1],
				category: a[0],
				resource: "global-tag",
				kind: "tag",
			};
		},
		validate: (a, f,) => validateNames(a, f,),
		description:
			"Update or rename (body name differs from the argument) a tag of a global tag category (admin). An omitted color is kept.",
		examples: [
			`dss global-tag update-tag department engineering --data '{"color":"#119911"}' --dry-run`,
		],
	},
	"delete-tag": {
		handler: async (c, a, f,) => {
			requireArgs(a, 2, commandUsage("global-tag", "delete-tag",),);
			if (executionMode(f,).dryRun) return dryRun("delete-tag", a, f, "if-exists",);
			const options = deleteOptions(f,);
			if (f["if-exists"] === true) {
				const current = await readIfExists(() => c.globalTags.getTag(a[0], a[1],),);
				if (!current) {
					return skipResult("global-tag", a[1], "missing", { kind: "tag", category: a[0], },);
				}
			}
			return c.globalTags.deleteTag(a[0], a[1], options,);
		},
		validate: (a, f,) => validateNames(a, f, "tag",),
		description: `Delete a tag from a global tag category (admin). Destructive. ${DELETE_NOTE}`,
		examples: [
			"dss global-tag delete-tag department engineering --dry-run",
			"dss global-tag delete-tag department engineering --deletion-mode REMOVE --if-exists",
		],
	},
},);
