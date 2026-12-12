import type { StableErrorCode, } from "../errors.js";
import { suggestSelectors, } from "./selector-suggestions.js";
import { commandSyntaxKeys, commandSyntaxTree, renderNodes, syntaxHasFlag, } from "./syntax.js";

/**
 * `dss resource action` commands close to a mistyped one (`flow map` -> `project map`,
 * `recipes list` -> `recipe list`), from the syntax tree, so the error names the fix.
 */
function commandSuggestions(resource: string, action: string | undefined,): string[] {
	const actionsByResource: Record<string, string[]> = {};
	for (const key of commandSyntaxKeys()) {
		const dot = key.indexOf(".",);
		(actionsByResource[key.slice(0, dot,)] ??= []).push(key.slice(dot + 1,),);
	}
	// An unknown resource with no close name gets no suggestions: the same action under
	// arbitrary resources (`pipelines list` -> `app list`) misleads more than it helps.
	if (
		!Object.hasOwn(actionsByResource, resource,)
		&& suggestSelectors(resource, actionsByResource,).length === 0
	) {
		return [];
	}
	return suggestSelectors(action ? `${resource}.${action}` : resource, actionsByResource,)
		.map((selector,) => `dss ${selector.replace(".", " ",)}`,);
}

function suggestionHint(suggestions: string[],): string {
	return suggestions.length > 0
		? `Did you mean ${
			suggestions.map((command,) => `\`${command}\``,).join(" or ",)
		}? ${COMMANDS_RUN_HINT}`
		: COMMANDS_RUN_HINT;
}

export const RESOURCE_NAMES = [
	"admin",
	"agent",
	"app",
	"batch",
	"business-app",
	"webapp",
	"api-service",
	"api-deployer",
	"bundle",
	"project-deployer",
	"project-git",
	"project-folder",
	"data-collection",
	"llm",
	"knowledge-bank",
	"macro",
	"plugin",
	"user",
	"group",
	"project",
	"project-library",
	"streaming-endpoint",
	"continuous-activity",
	"statistics",
	"discussion",
	"global-tag",
	"meaning",
	"messaging-channel",
	"workspace",
	"metrics",
	"doctor",
	"environment",
	"wiki",
	"dashboard",
	"insight",
	"data-quality",
	"feature-store",
	"analysis",
	"ml-task",
	"saved-model",
	"mlflow",
	"model-evaluation-store",
	"model-comparison",
	"evaluation-comparison",
	"future",
	"flow",
	"flow-zone",
	"dataset",
	"recipe",
	"job",
	"scenario",
	"folder",
	"variable",
	"connection",
	"code-env",
	"sql",
	"code",
	"notebook",
	"auth",
	"cleanup",
	"commands",
	"fixtures",
	"install-skill",
	"version",
]
	.sort();

const PROJECT_SCOPED_RESOURCES = new Set([
	"analysis",
	"data-quality",
	"dashboard",
	"knowledge-bank",
	"dataset",
	"llm",
	"flow",
	"flow-zone",
	"insight",
	"folder",
	"fixtures",
	"job",
	"notebook",
	"macro",
	"ml-task",
	"mlflow",
	"model-evaluation-store",
	"model-comparison",
	"evaluation-comparison",
	"recipe",
	"scenario",
	"sql",
	"variable",
	"saved-model",
	"wiki",
],);

export function inferRequiresProject(resource: string, action: string,): boolean {
	if (
		resource === "agent" || resource === "auth" || resource === "doctor" || resource === "commands"
		|| resource === "install-skill" || resource === "version"
	) return false;
	if (resource === "sql" && action === "query") return false;
	if (PROJECT_SCOPED_RESOURCES.has(resource,)) return true;
	// A project narrows these instance-level reads but isn't required.
	if (resource === "plugin" || resource === "environment") return false;
	if (resource === "project-git") return !action.startsWith("future-",);
	const syntax = commandSyntaxTree(resource, action,);
	return syntax !== undefined && syntaxHasFlag(syntax, "project-key",);
}

export class UsageError extends Error {
	readonly code: StableErrorCode;
	readonly hint?: string;
	readonly details?: Record<string, unknown>;

	constructor(
		message: string,
		code: StableErrorCode = "usage_error",
		hint?: string,
		details?: Record<string, unknown>,
	) {
		super(message,);
		this.name = "UsageError";
		this.code = code;
		this.hint = hint;
		this.details = details;
	}
}

export const COMMANDS_RUN_HINT =
	"Use `dss commands run --fields RESOURCE.ACTION` for scoped command discovery; use `dss commands run` for the action summary or `--output PATH` to export the full registry.";

export function unsupportedHelpFlag(): UsageError {
	return new UsageError(
		"Help screens are not supported.",
		"usage_error",
		COMMANDS_RUN_HINT,
		{ command: "dss commands run", },
	);
}

export function noCommandError(): UsageError {
	return new UsageError(
		"No command provided.",
		"usage_error",
		COMMANDS_RUN_HINT,
		{ command: "dss commands run", resources: RESOURCE_NAMES, },
	);
}

export function missingActionError(
	resource: string,
	validActions: string[],
	usage?: string,
): UsageError {
	return new UsageError(
		`Missing action for ${resource}.`,
		"usage_error",
		usage ?? COMMANDS_RUN_HINT,
		{ resource, validActions, },
	);
}

export function unknownResourceError(resource: string, action?: string,): UsageError {
	const suggestions = commandSuggestions(resource, action,);
	return new UsageError(
		`Unknown resource: ${resource}.`,
		"usage_error",
		suggestionHint(suggestions,),
		{
			resource,
			validResources: RESOURCE_NAMES,
			...(suggestions.length > 0 ? { suggestions, } : {}),
		},
	);
}

/**
 * Agents rarely mistype; they reuse plausible flags from other commands or
 * CLIs. When the command is known, the hint is its usage line, which lists
 * every flag it takes, so one error carries the fix without a discovery round
 * trip. `--json` gets its own hint: stdout is always JSON.
 */
export function unknownFlagError(
	flagLabel: string,
	resource?: string,
	action?: string,
): UsageError {
	const command = resource && action ? commandSyntaxTree(resource, action,) : undefined;
	// The envelope already names resource and action; the message stays the flag.
	const message = `Unknown flag: ${flagLabel}`;
	if (flagLabel === "--json") {
		return new UsageError(message, "unknown_flag", "Drop --json: stdout is always one JSON value.",);
	}
	return new UsageError(
		message,
		"unknown_flag",
		command ? `Usage: ${renderNodes(command,)}` : undefined,
	);
}

export function unknownActionError(
	resource: string,
	action: string | undefined,
	validActions: string[],
	hint?: string,
): UsageError {
	const suggestions = commandSuggestions(resource, action,);
	return new UsageError(
		`Unknown action: ${resource} ${action ?? ""}`.trim(),
		"usage_error",
		hint ?? suggestionHint(suggestions,),
		{ resource, action, validActions, ...(suggestions.length > 0 ? { suggestions, } : {}), },
	);
}

export function requireArgs(args: string[], count: number, usage: string,): void {
	if (args.length < count) {
		throw new UsageError(
			`Expected ${count} argument(s), got ${args.length}.\nUsage: ${usage}`,
			"missing_required_arg",
		);
	}
}

export function requireNoArgs(args: string[], usage: string,): void {
	if (args.length > 0) {
		throw new UsageError(
			`Unexpected argument(s): ${args.join(" ",)}.\nUsage: ${usage}`,
			"usage_error",
		);
	}
}
