#!/usr/bin/env node

import { homedir, } from "node:os";
import { resolve, } from "node:path";
import { redactArgv, } from "./cli/argv-redaction.js";
import {
	num,
	resultRecord,
	seenJsonInputCredentials,
	stringField,
	unknownJsonInput,
} from "./cli/coerce.js";
import { commands, } from "./cli/commands/index.js";
import type { CommandRegistryEntry, } from "./cli/contract.js";
import { ambientProjectKey, loadEnvFile, } from "./cli/env.js";
import { executionMode, parseArgs, rawPositionals, } from "./cli/flags.js";
import { cleanupInputIdentifierField, cleanupLedgerEntry, } from "./cli/helpers/cleanup.js";
import {
	commandFailureExitCode,
	CommandResultFailure,
	enqueueCliWarning,
	flushCliWarnings,
	isFailedWaitResult,
	isNotFoundError,
	outputFileActive,
	planResult,
	projectResultFields,
	setOutputFieldProjection,
	setOutputFile,
	stdoutJson,
	writeCommandResult,
} from "./cli/output.js";
import { requireEntryFlags, } from "./cli/required-inputs.js";
import { shapeCommandResult, } from "./cli/result-shapes.js";
import {
	currentCommandContext,
	resolveCredentials,
	resolveLoginCredentials,
} from "./cli/runtime.js";
import { suggestSelectors, } from "./cli/selector-suggestions.js";
import { commandSyntaxTree, commandUsage, syntaxHasFlag, } from "./cli/syntax.js";
import type { CommandMeta, } from "./cli/types.js";
import {
	COMMANDS_RUN_HINT,
	inferRequiresProject,
	missingActionError,
	noCommandError,
	requireArgs,
	RESOURCE_NAMES,
	unknownActionError,
	unknownFlagError,
	unknownResourceError,
	UsageError,
} from "./cli/usage.js";
import { cliVersionResult, } from "./cli/version.js";
import { assertDataikuUrlHasNoUserinfo, } from "./client-url.js";
import type { DataikuClient, } from "./client.js";
import { getCredentialsPath, } from "./config.js";
import {
	ClientValidationError,
	DataikuError,
	dataikuErrorCode,
	FORBIDDEN_HINT,
	NOT_FOUND_HINT,
	type StableErrorCode,
} from "./errors.js";
import {
	appendCleanupLedgerEntry,
	type CleanupLedgerEntry,
	findCleanupLedgerBindingViolation,
	preflightCleanupLedgerPath,
	readCleanupLedger,
	reserveCleanupLedgerDssUrl,
} from "./utils/cleanup-ledger.js";
import { canonicalDssUrl, } from "./utils/dss-url.js";
import { projectIncarnationHash, } from "./utils/project-incarnation.js";
import { sanitizeSecrets, } from "./utils/secret-sanitize.js";
let contract: typeof import("./cli/contract.js");
let commandRuntimeLoad: Promise<void> | undefined;

// Command definitions are resource-lazy; full contract metadata loads only
// after a valid action is selected or explicit discovery is requested.
function loadCommandRuntime(): Promise<void> {
	return commandRuntimeLoad ??= import("./cli/contract.js").then((module,) => {
		contract = module;
	},);
}

// Plan builders (and the command helpers they share with live handlers) load
// only for --plan; flag validation needs just the registry.
let planBuildersLoad: Promise<typeof import("./cli/plans.js")> | undefined;
function loadPlanBuilders(): Promise<typeof import("./cli/plans.js")> {
	return planBuildersLoad ??= import("./cli/plans.js");
}

// ---------------------------------------------------------------------------
// Arg parsing
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Command registry
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Agent-facing command inventory
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// .env auto-loading
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Auth commands (run before client creation)
// ---------------------------------------------------------------------------

interface ProjectScopedCleanupBinding {
	index: number;
	resource: string;
	action: string;
	projectKey: string;
	expectedProjectIncarnationHash: string;
}

interface CleanupLifecycleViolation {
	index: number;
	resource: string;
	action: string;
	reason: "missing" | "invalid" | "mismatch" | "unverifiable";
	field?: "project-key" | "project-incarnation";
	projectKey?: string;
	expectedProjectIncarnationHash?: string;
	currentProjectIncarnationHash?: string;
}

function inspectCleanupLifecycle(
	entries: CleanupLedgerEntry[],
): { bindings: ProjectScopedCleanupBinding[]; violation?: CleanupLifecycleViolation; } {
	const bindings: ProjectScopedCleanupBinding[] = [];
	for (const [index, entry,] of entries.entries()) {
		const parsed = parseArgs(entry.cleanup.argv,);
		if (parsed.flags["help"] === true) {
			throw new UsageError(`Cleanup step ${index} is a help request, not a cleanup action.`,);
		}
		const [resource, action,] = parsed.positional;
		if (resource === "app" && action === "delete-instance") {
			if (parsed.flags["unconfirmed-creation"] === true) continue;
			const expected = parsed.flags["expect-project-incarnation"];
			if (typeof expected !== "string") {
				return { bindings, violation: { index, resource, action, reason: "missing", }, };
			}
			if (!/^[0-9a-f]{64}$/.test(expected,)) {
				return { bindings, violation: { index, resource, action, reason: "invalid", }, };
			}
			continue;
		}
		if (resource === "project" && action === "delete") {
			const expected = parsed.flags["expect-project-incarnation"];
			if (typeof expected !== "string") {
				return { bindings, violation: { index, resource, action, reason: "missing", }, };
			}
			if (!/^[0-9a-f]{64}$/.test(expected,)) {
				return { bindings, violation: { index, resource, action, reason: "invalid", }, };
			}
			continue;
		}
		if (
			!resource || !action || !contract.isAllowedCleanupAction(resource, action,)
			|| !inferRequiresProject(resource, action,)
		) continue;
		const projectKey = parsed.flags["project-key"];
		if (typeof projectKey !== "string" || projectKey.trim().length === 0) {
			return {
				bindings,
				violation: {
					index,
					resource,
					action,
					reason: "missing",
					field: "project-key",
				},
			};
		}
		const expected = entry.projectIncarnationHash;
		if (typeof expected !== "string") {
			return {
				bindings,
				violation: {
					index,
					resource,
					action,
					reason: "missing",
					field: "project-incarnation",
					projectKey,
				},
			};
		}
		if (!/^[0-9a-f]{64}$/.test(expected,)) {
			return {
				bindings,
				violation: {
					index,
					resource,
					action,
					reason: "invalid",
					field: "project-incarnation",
					projectKey,
				},
			};
		}
		bindings.push({
			index,
			resource,
			action,
			projectKey,
			expectedProjectIncarnationHash: expected,
		},);
	}
	return { bindings, };
}

async function findProjectCleanupIncarnationViolation(
	client: DataikuClient,
	bindings: ProjectScopedCleanupBinding[],
): Promise<CleanupLifecycleViolation | undefined> {
	const currentHashes = new Map<string, string | undefined>();
	const missingProjects = new Set<string>();
	for (const binding of bindings) {
		if (missingProjects.has(binding.projectKey,)) continue;
		let current = currentHashes.get(binding.projectKey,);
		if (!currentHashes.has(binding.projectKey,)) {
			try {
				const details = await client.projects.get(binding.projectKey,);
				current = projectIncarnationHash(binding.projectKey, details,);
			} catch (error) {
				// A deleted project took its children with it, so there is no
				// replacement to protect: each step reports its own missing object.
				if (isNotFoundError(error,)) {
					missingProjects.add(binding.projectKey,);
					continue;
				}
				return { ...binding, reason: "unverifiable", field: "project-incarnation", };
			}
			currentHashes.set(binding.projectKey, current,);
		}
		if (current === undefined) {
			return { ...binding, reason: "unverifiable", field: "project-incarnation", };
		}
		if (current !== binding.expectedProjectIncarnationHash) {
			return {
				...binding,
				reason: "mismatch",
				field: "project-incarnation",
				currentProjectIncarnationHash: current,
			};
		}
	}
	return undefined;
}

async function runCleanup(flags: Record<string, string | boolean>,): Promise<{
	result: Record<string, unknown>;
	exitCode: number;
}> {
	const filePath = flags["file"];
	if (typeof filePath !== "string" || filePath.trim().length === 0) {
		throw new UsageError(`--file is required. Usage: ${contract.CLEANUP_USAGE}`,);
	}
	let entries: CleanupLedgerEntry[];
	try {
		entries = await readCleanupLedger(filePath,);
	} catch (error) {
		throw new UsageError(
			`Could not read cleanup ledger: ${error instanceof Error ? error.message : String(error,)}`,
		);
	}
	const ordered: CleanupLedgerEntry[] = [];
	for (let index = entries.length - 1; index >= 0; index--) ordered.push(entries[index],);
	const steps = ordered.map((entry, index,) => ({
		index,
		resource: entry.resource,
		action: entry.action,
		id: entry.id,
		name: entry.name,
		path: entry.path,
		projectKey: entry.projectKey,
		projectIncarnationHash: entry.projectIncarnationHash,
		dssUrl: typeof entry.dssUrl === "string" ? canonicalDssUrl(entry.dssUrl,) : null,
		cleanup: entry.cleanup,
	}),);
	if (flags["apply"] !== true) {
		return { result: { dryRun: true, steps, }, exitCode: 0, };
	}

	const { url, apiKey, projectKey, tlsRejectUnauthorized, caCertPath, } = resolveCredentials(flags,);
	if (!url) {
		throw new UsageError(
			"Missing Dataiku URL. Set DATAIKU_URL or pass --url.",
			"missing_required_flag",
		);
	}
	if (!apiKey) {
		throw new UsageError(
			"Missing API key. Set DATAIKU_API_KEY or pass --api-key.",
			"missing_required_flag",
		);
	}
	const requestTimeoutMs = num(flags["request-timeout"], "--request-timeout",);
	const retryMaxAttempts = num(flags["retries"], "--retries",);
	const { DataikuClient, } = await import("./client.js");
	const client = new DataikuClient({
		url,
		apiKey,
		projectKey,
		verbose: flags["verbose"] === true,
		requestTimeoutMs,
		retryMaxAttempts,
		tlsRejectUnauthorized,
		caCertPath,
	},);

	// Refuse before any DSS call when the ledger is not entirely bound to this
	// server: a mixed ledger must never partially apply.
	const bindingViolation = findCleanupLedgerBindingViolation(ordered, client.getBaseUrl(),);
	if (bindingViolation) {
		return {
			result: {
				applied: false,
				steps,
				bindingError: {
					entryIndex: bindingViolation.index,
					resource: bindingViolation.resource,
					action: bindingViolation.action,
					reason: bindingViolation.reason,
					expectedDssUrl: client.getBaseUrl(),
					...(bindingViolation.found === undefined
						? {}
						: { foundDssUrl: bindingViolation.found, }),
				},
			},
			exitCode: 2,
		};
	}

	// Lifecycle binding is as load-bearing as server binding. Validate the whole
	// reversed plan before step one so a later legacy app, project, or
	// project-scoped child entry cannot leave an earlier cleanup applied and then
	// fail on project-key reuse protection.
	const lifecycleInspection = inspectCleanupLifecycle(ordered,);
	const lifecycleViolation = lifecycleInspection.violation
		?? await findProjectCleanupIncarnationViolation(client, lifecycleInspection.bindings,);
	if (lifecycleViolation) {
		return {
			result: {
				applied: false,
				steps,
				lifecycleError: {
					entryIndex: lifecycleViolation.index,
					resource: lifecycleViolation.resource,
					action: lifecycleViolation.action,
					reason: lifecycleViolation.reason,
					...(lifecycleViolation.field === undefined ? {} : { field: lifecycleViolation.field, }),
					...(lifecycleViolation.projectKey === undefined
						? {}
						: { projectKey: lifecycleViolation.projectKey, }),
					...(lifecycleViolation.expectedProjectIncarnationHash === undefined
						? {}
						: {
							expectedProjectIncarnationHash: lifecycleViolation.expectedProjectIncarnationHash,
						}),
					...(lifecycleViolation.currentProjectIncarnationHash === undefined
						? {}
						: {
							currentProjectIncarnationHash: lifecycleViolation.currentProjectIncarnationHash,
						}),
				},
			},
			exitCode: 2,
		};
	}

	const applied: Array<Record<string, unknown>> = [];
	const secrets = [apiKey,];
	const failures: Array<Record<string, unknown>> = [];
	for (const [index, entry,] of ordered.entries()) {
		try {
			const parsed = parseArgs(entry.cleanup.argv,);
			const [resource, action, ...args] = parsed.positional;
			Object.assign(currentCommandContext, {
				resource,
				action,
				projectKey: parsed.flags["project-key"] as string | undefined,
			},);
			if (
				!resource || !action || !contract.isAllowedCleanupAction(resource, action,)
				|| !commands[resource]?.[action]
			) {
				throw new UsageError(`Invalid cleanup argv: ${entry.cleanup.argv.join(" ",)}`,);
			}
			const result = await commands[resource][action].handler(client, args, parsed.flags, secrets,);
			if (isFailedWaitResult(result,)) {
				const failure = {
					index,
					cleanup: entry.cleanup,
					error: buildErrorReport(new CommandResultFailure(result, 4,),),
				};
				failures.push(failure,);
				if (flags["continue-on-error"] !== true) {
					return {
						result: {
							applied: true,
							steps,
							results: applied,
							failures,
							...summarizeCleanupFailures(failures,),
						},
						exitCode: 2,
					};
				}
				continue;
			}
			applied.push({ index, cleanup: entry.cleanup, result, },);
		} catch (error) {
			const failure = {
				index,
				cleanup: entry.cleanup,
				error: buildErrorReport(error,),
			};
			failures.push(failure,);
			if (flags["continue-on-error"] !== true) {
				return {
					result: {
						applied: true,
						steps,
						results: applied,
						failures,
						...summarizeCleanupFailures(failures,),
					},
					exitCode: 2,
				};
			}
		}
	}
	return {
		result: {
			applied: true,
			steps,
			results: applied,
			failures,
			...summarizeCleanupFailures(failures,),
		},
		exitCode: failures.length > 0 ? 2 : 0,
	};
}

interface BatchStepResult {
	index: number;
	args: string[];
	resource?: string;
	action?: string;
	ok: boolean | null;
	result?: unknown;
	error?: ErrorReportEnvelope;
	skipped?: boolean;
}

function parseBatchSteps(payload: unknown,): string[][] {
	if (!Array.isArray(payload,)) {
		throw new UsageError(
			"Batch payload must be a JSON array of command-argument arrays.",
			"validation_failed",
			contract.BATCH_HINT,
			{ example: contract.BATCH_EXAMPLE_PAYLOAD, },
		);
	}
	return payload.map((step, index,) => {
		if (!Array.isArray(step,) || !step.every((token,) => typeof token === "string",)) {
			throw new UsageError(
				`Batch step ${index} must be an array of string arguments.`,
				"validation_failed",
				contract.BATCH_HINT,
			);
		}
		return step;
	},);
}

type CommandRegistry = Record<string, Record<string, CommandRegistryEntry>>;

const ALWAYS_ALLOWED_COMMAND_FLAGS: Record<string, true> = {
	json: true,
	verbose: true,
	fields: true,
	url: true,
	"api-key": true,
	"request-timeout": true,
	timeout: true,
	retries: true,
	insecure: true,
	"ca-cert": true,
	"project-key": true,
	plan: true,
	"dry-run": true,
};

const META_COMMAND_RESOURCES: Record<string, true> = {
	doctor: true,
	auth: true,
	"install-skill": true,
	agent: true,
	commands: true,
	version: true,
	cleanup: true,
	fixtures: true,
	batch: true,
};

const commandRegistryCache = new Map<string, CommandRegistry[string] | undefined>();

function cachedCommandRegistry(resource: string,): CommandRegistry[string] | undefined {
	if (!contract) return undefined;
	if (!commandRegistryCache.has(resource,)) {
		commandRegistryCache.set(resource, contract.buildCommandRegistry(resource,)[resource],);
	}
	return commandRegistryCache.get(resource,);
}

function supportedCommandFlags(entry: CommandRegistryEntry,): Record<string, true> {
	const supported: Record<string, true> = { ...ALWAYS_ALLOWED_COMMAND_FLAGS, };
	for (const flag of entry.flags) supported[flag.name] = true;
	for (const flag of entry.requiredFlags) supported[flag] = true;
	for (const flag of entry.optionalFlags) supported[flag] = true;
	for (const choice of entry.requiredOneOf ?? []) {
		for (const alternative of choice.oneOf) {
			for (const flag of alternative) supported[flag] = true;
		}
	}
	return supported;
}

/**
 * Resolve the registry field selectors for `commands run --fields`. Omitting the flag
 * selects the action summary; `--output` exports the full registry, but an explicitly supplied value carrying no selector is a
 * usage error: an agent that asked for a scoped subset must never be handed the full
 * registry instead.
 */
function commandRegistrySelectors(flags: Record<string, string | boolean>,): string[] {
	const fieldsFlag = flags["fields"];
	if (typeof fieldsFlag !== "string") return [];
	const selectors = fieldsFlag.split(",",).map((field,) => field.trim(),).filter((field,) =>
		field.length > 0,
	);
	if (selectors.length === 0) {
		throw new UsageError(
			"--fields requires at least one selector. Expected RESOURCE or RESOURCE.ACTION[.FIELD...].",
			"usage_error",
			COMMANDS_RUN_HINT,
			{ fields: fieldsFlag, },
		);
	}
	return selectors;
}

function validateSupportedCommandFlags(
	resource: string,
	action: string,
	flags: Record<string, string | boolean>,
): void {
	const entry = cachedCommandRegistry(resource,)?.[action];
	if (!entry) return;
	const supported = supportedCommandFlags(entry,);
	for (const flagName of Object.keys(flags,)) {
		if (supported[flagName] !== true) throw unknownFlagError(`--${flagName}`, resource, action,);
	}
	if (executionMode(flags,).dryRun && !entry.dryRun) {
		throw new UsageError(
			`--dry-run is not supported for ${resource} ${action}.`,
			"unknown_flag",
			entry.flags.some((flag,) => flag.name === "plan",)
				? "Remove --dry-run; use --plan to preview the mutation instead."
				: `Remove --dry-run; ${resource} ${action} has no dry-run mode.`,
		);
	}
	// Registry commands reject --plan in buildMutationPlan; meta commands never reach it.
	if (
		META_COMMAND_RESOURCES[resource] === true && executionMode(flags,).plan
		&& !entry.flags.some((flag,) => flag.name === "plan",)
	) {
		throw new UsageError(
			`--plan is only supported for mutating commands; ${resource} ${action} has no plan mode.`,
			"usage_error",
			`Remove --plan; ${resource} ${action} has no plan mode.`,
		);
	}
}

/**
 * The checks every dispatch path runs before a handler or plan builder:
 * supported flags, required positionals, and the command's own `validate`
 * hook. A missing positional is a usage error with the usage line, never a
 * handler crash; required flags stay with the handlers' own validation, which
 * names the specific alternatives.
 */
function validateCommandInvocation(
	resource: string,
	action: string,
	meta: CommandMeta,
	args: string[],
	flags: Record<string, string | boolean>,
): void {
	validateSupportedCommandFlags(resource, action, flags,);
	const entry = cachedCommandRegistry(resource,)?.[action];
	if (entry) requireEntryPositionals(entry, args,);
	// Command-local validation runs for live, --plan, and --dry-run alike, so a
	// bad identifier is a usage error before any plan is built or request made.
	meta.validate?.(args, flags,);
}

function requireEntryPositionals(entry: CommandRegistryEntry, args: string[],): void {
	const argCount = entry.positionalArguments.filter((positional,) => positional.required,).length;
	if (args.length < argCount) requireArgs(args, argCount, entry.usage,);
}

class BatchDryRunValidationComplete extends Error {
	constructor() {
		super("Batch dry-run validation reached client execution.",);
		this.name = "BatchDryRunValidationComplete";
	}
}

const batchDryRunClientTarget = function batchDryRunClientTarget(): void {};
const batchDryRunClientHandler: ProxyHandler<typeof batchDryRunClientTarget> = {
	get: (_target, property, receiver,) => {
		if (property === "then") return undefined;
		return receiver;
	},
	apply: () => {
		throw new BatchDryRunValidationComplete();
	},
};
const batchDryRunResource = new Proxy(
	batchDryRunClientTarget,
	batchDryRunClientHandler,
);
let batchDryRunClient: DataikuClient | undefined;

async function validateDryRunHandlerPreconditions(
	handler: CommandMeta["handler"],
	args: string[],
	flags: Record<string, string | boolean>,
): Promise<void> {
	const readsFromStdin = flags["stdin"] === true || flags["sql"] === "-";
	if (readsFromStdin) return;
	if (!batchDryRunClient) {
		const { DataikuClient, } = await import("./client.js");
		batchDryRunClient = new Proxy(
			new DataikuClient({
				url: "http://dry-run.invalid",
				apiKey: "dry-run-validation",
			},),
			{
				get: (_target, property,) => property === "then" ? undefined : batchDryRunResource,
			},
		);
	}
	try {
		await handler(batchDryRunClient, args, flags,);
	} catch (error) {
		if (error instanceof BatchDryRunValidationComplete) return;
		throw error;
	}
}

/**
 * The one validator for meta commands, shared by direct runs and batch
 * --dry-run: action, supported flags (incl. --plan/--dry-run), flag conflicts,
 * and required inputs. Returns the canonical action, or undefined for a
 * non-meta resource.
 */
async function validateMetaCommandInputs(
	resource: string,
	action: string | undefined,
	flags: Record<string, string | boolean>,
): Promise<string | undefined> {
	if (META_COMMAND_RESOURCES[resource] !== true) return undefined;
	await loadCommandRuntime();
	let resolved: string;
	if (resource === "auth") {
		const validActions = Object.keys(contract.AUTH_ACTIONS,);
		if (!action) throw missingActionError("auth", validActions, commandUsage("auth", "login",),);
		if (!contract.AUTH_ACTIONS[action]) {
			throw unknownActionError(
				"auth",
				action,
				validActions,
				"auth only supports 'login'. To check credentials/connectivity, run 'dss doctor'.",
			);
		}
		resolved = action;
	} else if (resource === "agent" || resource === "commands") {
		const only = resource === "agent" ? "contract" : "run";
		const usage = resource === "agent" ? contract.AGENT_CONTRACT_USAGE : contract.COMMANDS_USAGE;
		if (!action) throw missingActionError(resource, [only,], usage,);
		if (action !== only) throw unknownActionError(resource, action, [only,],);
		resolved = action;
	} else {
		if (action !== undefined && action !== "run") {
			throw unknownActionError(resource, action, ["run",],);
		}
		resolved = "run";
	}
	validateSupportedCommandFlags(resource, resolved, flags,);
	if (resource === "commands") commandRegistrySelectors(flags,);
	if (resource === "cleanup" || resource === "batch") {
		const entry = cachedCommandRegistry(resource,)?.run;
		if (entry) requireEntryFlags(resource, "run", flags, entry,);
	}
	if (resource === "cleanup" && flags["apply"] === true && executionMode(flags,).dryRun) {
		throw new UsageError("--dry-run and --apply are mutually exclusive.", "usage_error",);
	}
	if (resource === "install-skill") {
		const { AGENTS, } = await import("./skill.js");
		const agentFilter = typeof flags["agent"] === "string" ? flags["agent"] : undefined;
		if (agentFilter && !AGENTS[agentFilter]) {
			throw new UsageError(
				`Unknown agent: ${agentFilter}.`,
				"usage_error",
				COMMANDS_RUN_HINT,
				{ agent: agentFilter, validAgents: Object.keys(AGENTS,), },
			);
		}
	}
	return resolved;
}

async function validateBatchStep(
	argv: string[],
): Promise<
	{
		positional: string[];
		flags: Record<string, string | boolean>;
		resource?: string;
		action?: string;
	}
> {
	const { positional, flags, } = parseArgs(argv,);
	const resource = positional[0];
	const action = positional[1];
	if (flags["help"] === true) {
		scopedHelp(positional,);
		return { positional, flags, resource, action, };
	}
	if (!resource) throw noCommandError();
	const metaAction = await validateMetaCommandInputs(resource, action, flags,);
	if (metaAction) return { positional, flags, resource, action: metaAction, };
	const resourceActions = commands[resource];
	if (!resourceActions) throw unknownResourceError(resource, action,);
	if (!action) {
		throw missingActionError(resource, Object.keys(resourceActions,), `dss ${resource} <action>`,);
	}
	const meta = resourceActions[action];
	if (!meta) throw unknownActionError(resource, action, Object.keys(resourceActions,),);
	const stepArgs = positional.slice(2,);
	validateCommandInvocation(resource, action, meta, stepArgs, flags,);
	const entry = cachedCommandRegistry(resource,)?.[action];
	if (entry) requireEntryFlags(resource, action, flags, entry,);
	// A local handler does real work (it reads files), so dry-run stops at the pure validation.
	if (!meta.localHandler) await validateDryRunHandlerPreconditions(meta.handler, stepArgs, flags,);
	return { positional, flags, resource, action, };
}

function batchStepNeedsClient(argv: string[],): boolean {
	try {
		const { positional, flags, } = parseArgs(argv,);
		if (flags["help"] === true || executionMode(flags,).plan) return false;
		const resource = positional[0];
		if (!resource) return false;
		if (META_COMMAND_RESOURCES[resource] === true) return false;
		const action = positional[1];
		const localHandler = Object.hasOwn(commands, resource,) && action !== undefined
			? commands[resource][action]?.localHandler
			: undefined;
		return localHandler === undefined;
	} catch {
		return true;
	}
}

function batchStepCommandContext(argv: string[],): { resource?: string; action?: string; } {
	const [resource, action,] = rawPositionals(argv,);
	return { resource, action, };
}

function validateBatchStepMode(argv: string[], index: number,): void {
	let positional: string[];
	let flags: Record<string, string | boolean>;
	try {
		({ positional, flags, } = parseArgs(argv,));
	} catch {
		return;
	}
	if (flags["help"] === true) return;
	if (!executionMode(flags,).plan && !executionMode(flags,).dryRun) return;
	const resource = positional[0];
	const action = positional[1];
	if (!resource) return;
	if (META_COMMAND_RESOURCES[resource] === true) return;
	const resourceActions = commands[resource];
	if (!resourceActions) return;
	const meta = resourceActions[action ?? ""];
	if (!meta) return;
	const entry = cachedCommandRegistry(resource,)?.[action ?? ""];
	if (!entry) return;
	if (executionMode(flags,).plan && !entry.flags.some((flag,) => flag.name === "plan",)) {
		throw new UsageError(
			`Batch step ${index} requests --plan, which is not supported for ${resource} ${action}.`,
			"unknown_flag",
			"Remove --plan from the step; only mutating commands support --plan.",
		);
	}
	if (executionMode(flags,).dryRun && !entry.dryRun) {
		throw new UsageError(
			`Batch step ${index} requests --dry-run, which is not supported for ${resource} ${action}.`,
			"unknown_flag",
			"Remove --dry-run from the step.",
		);
	}
}

/**
 * Flags that only configure how the shared client is built. A batch builds one
 * client from its own flags, so a step carrying one would be silently ignored.
 * Meta commands (auth login, doctor) take their own connection flags.
 */
const BATCH_CONNECTION_FLAGS = [
	"url",
	"api-key",
	"insecure",
	"ca-cert",
	"request-timeout",
	"retries",
	"verbose",
] as const;

function validateBatchStepConnectionFlags(argv: string[], index: number,): void {
	let positional: string[];
	let flags: Record<string, string | boolean>;
	try {
		({ positional, flags, } = parseArgs(argv,));
	} catch {
		return;
	}
	const resource = positional[0];
	if (!resource || META_COMMAND_RESOURCES[resource] === true) return;
	for (const flag of BATCH_CONNECTION_FLAGS) {
		if (Object.hasOwn(flags, flag,)) {
			throw new UsageError(
				`Batch step ${index} sets --${flag}, which configures the connection shared by every step.`,
				"usage_error",
				`Remove --${flag} from the step and pass it on \`dss batch\` itself.`,
				{ step: index, flag, },
			);
		}
	}
}

/**
 * `--output PATH` is global: it writes one result, so a step cannot carry it.
 * Steps whose command declares its own `--output` keep it.
 */
function validateBatchStepOutputFlag(argv: string[], index: number,): void {
	let positional: string[];
	let flags: Record<string, string | boolean>;
	try {
		({ positional, flags, } = parseArgs(argv,));
	} catch {
		return;
	}
	const resource = positional[0];
	if (!resource || !Object.hasOwn(flags, "output",)) return;
	if (declaresOutputFlag(resource, positional[1],)) return;
	throw new UsageError(
		`Batch step ${index} sets --output, which writes one result for the whole invocation.`,
		"usage_error",
		"Remove --output from the step and pass it on `dss batch` itself.",
		{ step: index, flag: "output", },
	);
}

function validateBatchSteps(steps: string[][],): void {
	for (let index = 0; index < steps.length; index++) {
		validateBatchStepConnectionFlags(steps[index], index,);
		validateBatchStepOutputFlag(steps[index], index,);
		validateBatchStepMode(steps[index], index,);
	}
}

async function runInstallSkill(
	flags: Record<string, string | boolean>,
): Promise<Record<string, unknown>> {
	const { AGENTS, detectAgents, findWorkspaceRoot, installSkill, planSkillInstalls, } = await import(
		"./skill.js"
	);
	const agentFilter = typeof flags["agent"] === "string" ? flags["agent"] : undefined;
	const isGlobal = flags["global"] === true;
	const targetDir = typeof flags["target"] === "string" ? flags["target"] : undefined;

	const targets = (() => {
		if (!agentFilter) return detectAgents();
		const def = AGENTS[agentFilter];
		if (!def) {
			throw new UsageError(
				`Unknown agent: ${agentFilter}.`,
				"usage_error",
				COMMANDS_RUN_HINT,
				{ agent: agentFilter, validAgents: Object.keys(AGENTS,), },
			);
		}
		return [{ id: agentFilter, def, via: "flag" as const, },];
	})();

	if (flags["list-agents"] === true) {
		return {
			agents: targets.map((target,) => ({
				id: target.id,
				name: target.def.name,
				via: target.via,
			}),),
		};
	}

	if (targets.length === 0) {
		throw new UsageError(
			"No coding agents detected.",
			"usage_error",
			"Use --agent NAME to choose one of the supported agents.",
			{ validAgents: Object.keys(AGENTS,), },
		);
	}

	const scope = isGlobal ? "global" : "project";
	const cwd = isGlobal
		? homedir()
		: targetDir
		? resolve(targetDir,)
		: findWorkspaceRoot(process.cwd(),);
	const installed = planSkillInstalls(targets, { global: isGlobal, cwd, },);

	if (executionMode(flags,).plan) {
		return planResult("install-skill", "run", {
			identifiers: { scope, target: cwd, },
			payload: { installed, },
			idempotency: "none",
			asyncKind: "none",
			exitCodesOnFailure: { usage: 1, error: 2, transient: 3, },
			plannedAndDryRun: executionMode(flags,).dryRun,
		},);
	}

	return {
		scope,
		target: cwd,
		installed: executionMode(flags,).dryRun
			? installed
			: installSkill(targets, { global: isGlobal, cwd, },),
		...(executionMode(flags,).dryRun ? { dryRun: true, } : {}),
	};
}

const META_PLAN_EXIT_CODES: Record<string, number> = { usage: 1, error: 2, transient: 3, };

function authLoginPlan(flags: Record<string, string | boolean>,): Record<string, unknown> {
	const { url, apiKey, projectKey, tlsSettings, } = resolveLoginCredentials(flags,);

	if (!url || !apiKey) {
		throw new UsageError(
			"Missing --url and/or --api-key for auth login.",
			"missing_required_flag",
			"Pass --url and --api-key, or set DATAIKU_URL and DATAIKU_API_KEY.",
			{ requiredFlags: ["url", "api-key",], env: ["DATAIKU_URL", "DATAIKU_API_KEY",], },
		);
	}
	assertDataikuUrlHasNoUserinfo(url.trim(),);

	const payload: Record<string, unknown> = { apiKeyProvided: true, };
	if (projectKey) payload.projectKey = projectKey;
	if (tlsSettings.tlsRejectUnauthorized !== undefined) {
		payload.tlsRejectUnauthorized = tlsSettings.tlsRejectUnauthorized;
	}
	if (tlsSettings.caCertPath) payload.caCertPath = tlsSettings.caCertPath;
	const configTarget = getCredentialsPath();

	return planResult("auth", "login", {
		identifiers: {
			url: url.trim().replace(/\/+$/, "",),
			configTarget,
		},
		payload,
		localWrites: [{ path: configTarget, target: "credentials", redacted: ["apiKey",], },],
		idempotency: "convergent",
		asyncKind: "none",
		exitCodesOnFailure: META_PLAN_EXIT_CODES,
	},);
}

function cleanupPlan(flags: Record<string, string | boolean>,): Record<string, unknown> {
	const filePath = flags["file"];
	if (typeof filePath !== "string" || filePath.trim().length === 0) {
		throw new UsageError(`--file is required. Usage: ${contract.CLEANUP_USAGE}`,);
	}
	return planResult("cleanup", "run", {
		identifiers: { file: filePath, },
		payload: {
			apply: flags["apply"] === true,
			continueOnError: flags["continue-on-error"] === true,
		},
		idempotency: "none",
		asyncKind: "none",
		exitCodesOnFailure: META_PLAN_EXIT_CODES,
		plannedAndDryRun: executionMode(flags,).dryRun,
	},);
}

function batchPlan(flags: Record<string, string | boolean>,): Record<string, unknown> {
	const payload = unknownJsonInput(flags,);
	if (payload === undefined) {
		throw new UsageError(
			`Provide steps via --data, --data-file, or --stdin. Usage: ${contract.BATCH_USAGE}`,
			"missing_required_flag",
			contract.BATCH_HINT,
		);
	}
	const steps = parseBatchSteps(payload,);
	return planResult("batch", "run", {
		identifiers: {
			total: steps.length,
			needsClient: steps.some((argv,) => batchStepNeedsClient(argv,),),
		},
		payload: {
			steps: steps.map((argv,) => redactArgv(argv,),),
			continueOnError: flags["continue-on-error"] === true,
			dryRun: executionMode(flags,).dryRun,
		},
		idempotency: "none",
		asyncKind: "none",
		exitCodesOnFailure: contract.BATCH_PLAN_EXIT_CODES,
		plannedAndDryRun: executionMode(flags,).dryRun,
	},);
}

async function runMetaCommand(
	resource: string,
	rawAction: string | undefined,
	flags: Record<string, string | boolean>,
): Promise<{ action: string; result: unknown; exitCode: number; } | undefined> {
	const action = await validateMetaCommandInputs(resource, rawAction, flags,);
	if (action === undefined) return undefined;
	currentCommandContext.action = action;
	const plan = executionMode(flags,).plan;
	switch (resource) {
		case "doctor": {
			const { runDoctor, } = await import("./cli/doctor.js");
			const { result, exitCode, } = await runDoctor(flags,);
			return { action, result, exitCode, };
		}
		case "auth":
			if (plan) return { action, result: authLoginPlan(flags,), exitCode: 0, };
			return { action, result: await contract.AUTH_ACTIONS[action].handler(flags,), exitCode: 0, };
		case "install-skill":
			return { action, result: await runInstallSkill(flags,), exitCode: 0, };
		case "agent":
			return { action, result: contract.buildAgentContract(), exitCode: 0, };
		case "version":
			return { action, result: cliVersionResult(), exitCode: 0, };
		case "fixtures": {
			const { runFixtures, } = await import("./cli/doctor.js");
			return { action, result: await runFixtures(flags,), exitCode: 0, };
		}
		case "cleanup": {
			if (plan) return { action, result: cleanupPlan(flags,), exitCode: 0, };
			const { result, exitCode, } = await runCleanup(flags,);
			return { action, result, exitCode, };
		}
		case "batch": {
			if (plan) return { action, result: batchPlan(flags,), exitCode: 0, };
			const { result, exitCode, } = await runBatch(flags,);
			return { action, result, exitCode, };
		}
		default:
			return { action, result: await commandsRunResult(flags,), exitCode: 0, };
	}
}

/** Discovery never dispatches the requested operation, reads a payload, or writes an output file. */
function scopedHelp([resource, action,]: string[],): Record<string, unknown> {
	if (resource === undefined) return { resources: RESOURCE_NAMES, hint: COMMANDS_RUN_HINT, };
	if (!RESOURCE_NAMES.includes(resource,)) throw unknownResourceError(resource, action,);
	const entries = cachedCommandRegistry(resource,);
	if (!entries) throw unknownResourceError(resource, action,);
	if (action === undefined) {
		return {
			resource,
			actions: Object.keys(entries,).sort(),
			hint: `dss ${resource} ACTION --help`,
		};
	}
	if (!Object.hasOwn(entries, action,)) {
		throw unknownActionError(resource, action, Object.keys(entries,),);
	}
	return contract.compactCommandEntry(entries[action],);
}

const COMMAND_SEARCH_LIMIT = 5;

async function commandsRunResult(flags: Record<string, string | boolean>,): Promise<unknown> {
	const query = flags["contains"];
	if (typeof query === "string") {
		const resource = query.trim().toLowerCase();
		const index = RESOURCE_NAMES.includes(resource,)
			? `List all ${resource} actions: dss agent contract --fields commands.actions.${resource}`
			: undefined;
		if (
			flags["fields"] !== undefined || flags["output"] !== undefined || flags["full"] !== undefined
		) {
			throw new UsageError(
				"--contains cannot be combined with --fields, --output or --full.",
				"usage_error",
				index ?? contract.COMMANDS_USAGE,
			);
		}
		const matches = contract.searchCommands(query,);
		if (matches.length > COMMAND_SEARCH_LIMIT) {
			enqueueCliWarning({
				code: "results_truncated",
				shown: COMMAND_SEARCH_LIMIT,
				total: matches.length,
				hint: index ?? "Add words to --contains to narrow the search.",
			},);
		} else if (index) {
			enqueueCliWarning({ code: "action_index", hint: index, },);
		}
		return matches.slice(0, COMMAND_SEARCH_LIMIT,);
	}
	const selectors = commandRegistrySelectors(flags,);
	const outputPath = flags["output"];
	if (selectors.length === 0 && typeof outputPath !== "string") {
		return contract.commandActionSummary();
	}
	const registry: CommandRegistry = selectors.length === 0 ? contract.buildCommandRegistry() : {};
	const knownSelectors: string[] = [];
	const unknownSelectors: Record<string, { error: UsageError; suggestions: string[]; }> = {};
	for (const selector of selectors) {
		const selectorParts = selector.split(".",);
		if (selectorParts.some((part,) => part.length === 0,)) {
			throw new UsageError(
				`Invalid --fields selector: ${selector}. Expected RESOURCE or RESOURCE.ACTION[.FIELD...].`,
				"usage_error",
				contract.COMMANDS_USAGE,
				{ selector, },
			);
		}
		const [selectedResource, selectedAction,] = selectorParts;
		const resourceActions = cachedCommandRegistry(selectedResource,);
		const error = !resourceActions
			? unknownResourceError(selectedResource,)
			: selectedAction && !resourceActions[selectedAction]
			? unknownActionError(selectedResource, selectedAction, Object.keys(resourceActions,),)
			: undefined;
		if (resourceActions && !error) {
			registry[selectedResource] = resourceActions;
			knownSelectors.push(selector,);
			continue;
		}
		unknownSelectors[selector] = {
			error: error!,
			suggestions: suggestSelectors(selector, contract.commandActionSummary(),),
		};
	}
	const unknownNames = Object.keys(unknownSelectors,);
	if (unknownNames.length > 0) {
		if (knownSelectors.length === 0 && selectors.length > 0) {
			const { error, suggestions, } = unknownSelectors[unknownNames[0]];
			// The shared error suggests `dss resource action` commands; here the fix is a selector.
			const hint = suggestions.length === 0
				? COMMANDS_RUN_HINT
				: `Did you mean ${
					suggestions.map((name,) => `\`--fields ${name}\``,).join(" or ",)
				}? ${COMMANDS_RUN_HINT}`;
			const { suggestions: _commandSuggestions, ...details } = error.details ?? {};
			throw new UsageError(error.message, error.code, hint, {
				...details,
				...(suggestions.length > 0 ? { suggestions, } : {}),
			},);
		}
		enqueueCliWarning({
			code: "unknown_fields",
			fields: unknownNames,
			suggestions: Object.fromEntries(
				unknownNames.flatMap((name,) =>
					unknownSelectors[name].suggestions.length > 0
						? [[name, unknownSelectors[name].suggestions,],]
						: [],
				),
			),
			hint:
				"Unknown selectors were skipped; the result holds the known ones. Run `dss commands run` for resource/action names.",
		},);
	}
	// On stdout a bare RESOURCE selector lists its actions (usage, description, side effect):
	// the full entries (flags, schemas, examples) run 30-55 KB per resource, more than an agent
	// can read in one result. RESOURCE.ACTION is the compact entry (`compactCommandEntry`)
	// unless --full asks for the registry entry; --output and deep selectors
	// (RESOURCE.ACTION.FIELD) always resolve against the full entry.
	const fullSelectors = typeof outputPath === "string"
		? knownSelectors
		: knownSelectors.filter((selector,) => selector.includes(".",),);
	const selectedRegistry: Record<string, unknown> = selectors.length === 0 ? registry : {};
	if (fullSelectors.length > 0) {
		Object.assign(
			selectedRegistry,
			projectResultFields(
				registry,
				fullSelectors,
				() => Object.keys(contract.commandActionSummary(),).sort(),
			),
		);
	}
	if (typeof outputPath !== "string" && flags["full"] !== true) {
		for (const selector of fullSelectors) {
			const [selectedResource, selectedAction, ...path] = selector.split(".",);
			if (path.length > 0) continue;
			selectedRegistry[selector] = contract.compactCommandEntry(
				registry[selectedResource][selectedAction],
			);
		}
	}
	for (const resource of knownSelectors) {
		if (fullSelectors.includes(resource,)) continue;
		selectedRegistry[resource] = Object.fromEntries(
			Object.entries(registry[resource],).map(([action, entry,],) => [
				action,
				{ usage: entry.usage, description: entry.description, sideEffect: entry.sideEffect, },
			],),
		);
	}
	if (typeof outputPath === "string") {
		const exported = selectedRegistry;
		await Bun.write(outputPath, `${JSON.stringify(exported,)}\n`,);
		return { path: outputPath, };
	}
	return selectedRegistry;
}

/**
 * Cleanup-ledger support is checked before a handler runs so an unsupported
 * `--record-cleanup` fails without mutating DSS. Direct dispatch and batch steps
 * share this guard.
 */
function assertCleanupLedgerSupported(
	resource: string,
	action: string,
	flags: Record<string, string | boolean>,
): void {
	if (typeof flags["record-cleanup"] !== "string" || executionMode(flags,).dryRun) return;
	if (!contract.supportsCleanupLedger(resource, action,)) {
		throw new UsageError(`--record-cleanup is not supported for ${resource} ${action}.`,);
	}
	const pinnedField = cleanupInputIdentifierField(resource, action,);
	if (pinnedField !== undefined && flags["stdin"] === true) {
		throw new UsageError(
			`${resource} ${action} cannot combine --record-cleanup with --stdin because the cleanup identifier cannot be replayed from a consumed stream.`,
			"conflicting_input_sources",
			`Use --data or --data-file so the ${pinnedField} remains available for the cleanup ledger.`,
		);
	}
}

/**
 * Preflight a requested cleanup ledger path before any remote mutation so an
 * unwritable (or unwritable-to-be) ledger fails fast with no DSS-side change.
 * Project-scoped child creates also capture the containing project's immutable
 * incarnation here, before the mutation. Direct dispatch and batch steps share
 * this boundary, and dry-run/preview runs never touch the ledger.
 */
async function preflightCleanupLedgerForFlags(
	client: DataikuClient,
	flags: Record<string, string | boolean>,
	resource: string,
	action: string,
	fallbackProjectKey: string | undefined,
): Promise<{ projectKey: string; projectIncarnationHash: string; } | undefined> {
	if (executionMode(flags,).dryRun) return;
	const ledgerPath = flags["record-cleanup"];
	if (typeof ledgerPath !== "string") return;
	if (ledgerPath.trim().length === 0) {
		throw new UsageError("--record-cleanup requires a non-empty file path.", "validation_failed",);
	}
	const assertExistingEntriesBound = async (): Promise<void> => {
		let entries: CleanupLedgerEntry[];
		try {
			entries = await readCleanupLedger(ledgerPath,);
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code === "ENOENT") return;
			throw error;
		}
		const violation = findCleanupLedgerBindingViolation(entries, client.getBaseUrl(),);
		if (violation) {
			throw new UsageError(
				`Existing cleanup ledger entry ${
					violation.index + 1
				} is not bound to the configured DSS server.`,
				"validation_failed",
				"Use a new cleanup ledger path, or run the mutation against the DSS server already bound to this ledger.",
				{
					entryIndex: violation.index,
					resource: violation.resource,
					action: violation.action,
					reason: violation.reason,
				},
			);
		}
	};
	try {
		await preflightCleanupLedgerPath(ledgerPath,);
		await assertExistingEntriesBound();
		await reserveCleanupLedgerDssUrl(ledgerPath, client.getBaseUrl(),);
		// Re-read after winning the atomic reservation. This catches an entry
		// appended between the initial compatibility check and reservation.
		await assertExistingEntriesBound();
	} catch (error) {
		if (error instanceof UsageError) throw error;
		throw new UsageError(
			`Could not preflight cleanup ledger: ${error instanceof Error ? error.message : String(error,)}`,
			"validation_failed",
		);
	}
	if (resource === "app" || resource === "project" || !inferRequiresProject(resource, action,)) {
		return undefined;
	}
	const cleanupProjectKey = typeof flags["project-key"] === "string"
		? flags["project-key"]
		: fallbackProjectKey;
	if (!cleanupProjectKey || cleanupProjectKey.trim().length === 0) {
		throw new UsageError(
			"Cannot record project-scoped cleanup without an explicit project key.",
			"validation_failed",
		);
	}
	const details = await client.projects.get(cleanupProjectKey,);
	const incarnation = projectIncarnationHash(cleanupProjectKey, details,);
	if (!incarnation) {
		throw new ClientValidationError(
			`DSS did not return creationTag identity for project ${cleanupProjectKey}.`,
			"validation_failed",
			"Refusing to record child cleanup because project-key reuse cannot be excluded.",
			{ projectKey: cleanupProjectKey, },
		);
	}
	return { projectKey: cleanupProjectKey, projectIncarnationHash: incarnation, };
}

/**
 * What the command result already says about the created object, so a failed
 * ledger write never hides it: the `created`/`saved` receipt, the object `id`
 * and `name`, and the project key DSS landed it in. Fields stay distinct (a
 * name is not an id) and absent ones are omitted rather than guessed.
 */
function createdObjectFromResult(
	result: unknown,
	fallbackProjectKey: string | undefined,
): Record<string, string> {
	const record = resultRecord(result,);
	const created = stringField(record, ["created", "saved", "usedProjectKey",],);
	const id = stringField(record, ["id",],);
	const name = stringField(record, ["name",],);
	const projectKey = stringField(record, ["projectKey", "usedProjectKey", "targetProjectKey",],)
		?? fallbackProjectKey;
	return {
		...(created ? { created, } : {}),
		...(id ? { id, } : {}),
		...(name ? { name, } : {}),
		...(projectKey ? { projectKey, } : {}),
	};
}

/**
 * Append the cleanup entry for a completed handler result. Callers must call
 * this before any failure exit code is raised: an indeterminate post-POST
 * outcome stays addressable only when the ledger records it first. Eligibility
 * (dry runs, skipped work, an explicit `cleanupEligible:false`) is decided by
 * `cleanupLedgerEntry`, never here.
 *
 * The mutation has already happened when this runs, so every failure here is
 * an `ambiguous_outcome` that says so (`mutationSucceeded: true`,
 * `cleanupRecorded: false`) and carries the created identifier/project key:
 * callers must never retry the create, only clean up or record it themselves.
 */
async function recordCleanupLedgerEntry(
	client: DataikuClient,
	resource: string,
	action: string,
	args: string[],
	flags: Record<string, string | boolean>,
	result: unknown,
	projectKey: string | undefined,
	cleanupProjectBinding?: { projectKey: string; projectIncarnationHash: string; },
): Promise<void> {
	const ledgerPath = flags["record-cleanup"];
	if (typeof ledgerPath !== "string" || executionMode(flags,).dryRun) return;
	const entry = cleanupLedgerEntry(resource, action, args, flags, result, projectKey,);
	if (entry) {
		let boundEntry = entry;
		try {
			const parsed = parseArgs(entry.cleanup.argv,);
			const [cleanupResource, cleanupAction,] = parsed.positional;
			if (
				cleanupResource && cleanupAction
				&& !(cleanupResource === "app" && cleanupAction === "delete-instance")
				&& contract.isAllowedCleanupAction(cleanupResource, cleanupAction,)
				&& inferRequiresProject(cleanupResource, cleanupAction,)
			) {
				const cleanupProjectKey = parsed.flags["project-key"];
				if (typeof cleanupProjectKey !== "string" || cleanupProjectKey.trim().length === 0) {
					throw new ClientValidationError(
						"Cannot record project-scoped cleanup without an explicit project key.",
						"validation_failed",
					);
				}
				if (!cleanupProjectBinding || cleanupProjectBinding.projectKey !== cleanupProjectKey) {
					throw new ClientValidationError(
						`Cleanup target project ${cleanupProjectKey} does not match the project incarnation captured before mutation.`,
						"validation_failed",
						"Refusing to record child cleanup without a matching pre-mutation project binding.",
						{ projectKey: cleanupProjectKey, },
					);
				}
				boundEntry = {
					...entry,
					projectKey: cleanupProjectKey,
					projectIncarnationHash: cleanupProjectBinding.projectIncarnationHash,
				};
			}
			await appendCleanupLedgerEntry(ledgerPath, boundEntry, client.getBaseUrl(),);
		} catch (error) {
			throw new ClientValidationError(
				`Mutation completed but the cleanup entry for ${resource} ${action} could not be recorded: ${
					error instanceof Error ? error.message : String(error,)
				}`,
				"ambiguous_outcome",
				"The mutation already succeeded: do not retry it. Remove the created object manually, or record cleanup only after capturing its server and project-incarnation bindings.",
				{
					resource,
					action,
					ledgerPath,
					mutationSucceeded: true,
					cleanupRecorded: false,
					...createdObjectFromResult(result, projectKey,),
					cleanup: boundEntry.cleanup,
					...(boundEntry.projectIncarnationHash === undefined
						? {}
						: { projectIncarnationHash: boundEntry.projectIncarnationHash, }),
				},
			);
		}
		return;
	}
	const record = resultRecord(result,);
	if (record.skipped !== undefined || record.cleanupEligible === false) return;
	throw new ClientValidationError(
		`Mutation completed but no cleanup entry could be derived for ${resource} ${action}.`,
		"ambiguous_outcome",
		"The mutation already succeeded: do not retry it. Inspect the created object and remove it manually; the requested cleanup ledger does not contain it.",
		{
			resource,
			action,
			ledgerPath,
			mutationSucceeded: true,
			cleanupRecorded: false,
			...createdObjectFromResult(result, projectKey,),
		},
	);
}

async function runBatch(flags: Record<string, string | boolean>,): Promise<{
	result: Record<string, unknown>;
	exitCode: number;
}> {
	const payload = unknownJsonInput(flags,);
	if (payload === undefined) {
		throw new UsageError(
			`Provide steps via --data, --data-file, or --stdin. Usage: ${contract.BATCH_USAGE}`,
			"missing_required_flag",
			contract.BATCH_HINT,
		);
	}
	const steps = parseBatchSteps(payload,);

	if (executionMode(flags,).dryRun) {
		const batchProjectKey = typeof flags["project-key"] === "string"
			? flags["project-key"]
			: ambientProjectKey();
		const planned = await Promise.all(steps.map(async (argv, index,) => {
			const context = batchStepCommandContext(argv,);
			Object.assign(currentCommandContext, { ...context, projectKey: batchProjectKey, },);
			try {
				validateBatchStepConnectionFlags(argv, index,);
				validateBatchStepOutputFlag(argv, index,);
				validateBatchStepMode(argv, index,);
				const step = await validateBatchStep(argv,);
				Object.assign(currentCommandContext, {
					resource: step.resource,
					action: step.action,
					projectKey: typeof step.flags["project-key"] === "string"
						? step.flags["project-key"]
						: batchProjectKey,
				},);
				return {
					index,
					args: redactArgv(argv,),
					resource: step.resource,
					action: step.action,
					runnable: true,
				};
			} catch (error) {
				// Steps validate concurrently; the shared context may belong to a sibling.
				const envelope = buildErrorReport(error, {
					...context,
					projectKey: explicitProjectKey(argv,) ?? batchProjectKey,
				},);
				return {
					index,
					args: redactArgv(argv,),
					resource: context.resource,
					action: context.action,
					runnable: false,
					error: envelope,
				};
			}
		},),);
		return {
			result: { dryRun: true, total: steps.length, steps: planned, },
			exitCode: planned.every((step,) => step.runnable,) ? 0 : 1,
		};
	}

	validateBatchSteps(steps,);

	let projectKey = typeof flags["project-key"] === "string"
		? flags["project-key"]
		: ambientProjectKey();
	let client: DataikuClient | undefined;
	let secrets: readonly string[] | undefined;
	const needsClient = steps.some((argv,) => batchStepNeedsClient(argv,),);
	if (needsClient) {
		const {
			url,
			apiKey,
			projectKey: resolvedProjectKey,
			tlsRejectUnauthorized,
			caCertPath,
		} = resolveCredentials(flags,);
		projectKey = resolvedProjectKey;
		if (!url) {
			throw new UsageError(
				"Missing Dataiku URL.",
				"missing_required_flag",
				"Set DATAIKU_URL or pass --url.",
				{
					requiredFlags: ["url",],
					env: ["DATAIKU_URL",],
				},
			);
		}
		if (!apiKey) {
			throw new UsageError(
				"Missing API key.",
				"missing_required_flag",
				"Set DATAIKU_API_KEY or pass --api-key.",
				{
					requiredFlags: ["api-key",],
					env: ["DATAIKU_API_KEY",],
				},
			);
		}
		secrets = [apiKey,];
		const { DataikuClient, } = await import("./client.js");
		client = new DataikuClient({
			url,
			apiKey,
			projectKey,
			verbose: flags["verbose"] === true,
			requestTimeoutMs: num(flags["request-timeout"], "--request-timeout",),
			retryMaxAttempts: num(flags["retries"], "--retries",),
			tlsRejectUnauthorized,
			caCertPath,
		},);
	}

	const continueOnError = flags["continue-on-error"] === true;
	const results: BatchStepResult[] = [];
	let firstFailureExit: number | undefined;

	for (let index = 0; index < steps.length; index++) {
		const argv = steps[index];
		const context = batchStepCommandContext(argv,);
		let resource = context.resource;
		let action = context.action;
		if (firstFailureExit !== undefined && !continueOnError) {
			results.push({ index, args: redactArgv(argv,), resource, action, ok: null, skipped: true, },);
			continue;
		}
		Object.assign(currentCommandContext, {
			resource,
			action,
			projectKey,
		},);
		try {
			const { positional, flags: stepFlags, } = parseArgs(argv,);
			resource = positional[0];
			action = positional[1];
			Object.assign(currentCommandContext, {
				resource,
				action,
				projectKey: typeof stepFlags["project-key"] === "string"
					? stepFlags["project-key"]
					: projectKey,
			},);
			if (stepFlags["help"] === true) {
				results.push({
					index,
					args: redactArgv(argv,),
					resource,
					action,
					ok: true,
					result: scopedHelp(positional,),
				},);
				continue;
			}
			if (!resource) throw noCommandError();
			const metaCommand = await runMetaCommand(resource, action, stepFlags,);
			let result: unknown;
			if (metaCommand) {
				action = metaCommand.action;
				currentCommandContext.action = action;
				if (metaCommand.exitCode !== 0) {
					throw new CommandResultFailure(metaCommand.result, metaCommand.exitCode,);
				}
				result = metaCommand.result;
			} else {
				const resourceActions = commands[resource];
				if (!resourceActions) throw unknownResourceError(resource, action,);
				if (!action) {
					throw missingActionError(resource, Object.keys(resourceActions,), `dss ${resource} <action>`,);
				}
				const meta = resourceActions[action];
				if (!meta) throw unknownActionError(resource, action, Object.keys(resourceActions,),);
				const stepArgs = positional.slice(2,);
				validateCommandInvocation(resource, action, meta, stepArgs, stepFlags,);
				if (executionMode(stepFlags,).plan) {
					result = (await loadPlanBuilders()).buildMutationPlan(
						resource,
						action,
						meta,
						stepArgs,
						stepFlags,
					);
				} else if (meta.localHandler) {
					result = await meta.localHandler(stepArgs, stepFlags,);
				} else {
					if (!client) {
						throw new UsageError(
							"Missing Dataiku URL.",
							"missing_required_flag",
							"Set DATAIKU_URL or pass --url.",
							{ requiredFlags: ["url",], env: ["DATAIKU_URL",], },
						);
					}
					assertCleanupLedgerSupported(resource, action, stepFlags,);
					const cleanupProjectBinding = await preflightCleanupLedgerForFlags(
						client,
						stepFlags,
						resource,
						action,
						projectKey,
					);
					result = await meta.handler(client, stepArgs, stepFlags, secrets,);
					result = shapeCommandResult(resource, action, result, stepFlags,);
					await recordCleanupLedgerEntry(
						client,
						resource,
						action,
						stepArgs,
						stepFlags,
						result,
						projectKey,
						cleanupProjectBinding,
					);
				}
				const failureExitCode = commandFailureExitCode(result,);
				if (failureExitCode !== undefined) throw new CommandResultFailure(result, failureExitCode,);
			}
			const stepFieldsFlag = stepFlags["fields"];
			const stepFields = typeof stepFieldsFlag === "string"
				? stepFieldsFlag.split(",",).map((field,) => field.trim(),).filter((field,) =>
					field.length > 0,
				)
				: [];
			const stepResult = stepFields.length > 0 && !(resource === "commands" && action === "run")
				? projectResultFields(result, stepFields,)
				: result;
			results.push({
				index,
				args: redactArgv(argv,),
				resource,
				action,
				ok: true,
				result: stepResult,
			},);
		} catch (error) {
			// The step's own --project-key names the failing project; the outer one applies only when the step has none.
			const stepProjectKey = explicitProjectKey(argv,);
			const envelope = buildErrorReport(
				error,
				stepProjectKey === undefined
					? undefined
					: { ...rawCommandContext(), projectKey: stepProjectKey, },
			);
			results.push({ index, args: redactArgv(argv,), resource, action, ok: false, error: envelope, },);
			if (firstFailureExit === undefined) firstFailureExit = envelope.exitCode;
		}
	}

	const ok = firstFailureExit === undefined;
	const failureSummary = summarizeFailureEnvelopes(
		results.flatMap((step,) => step.error ? [{ index: step.index, error: step.error, },] : [],),
	);
	return {
		result: {
			ok,
			total: steps.length,
			completed: results.filter((step,) => step.ok !== null,).length,
			...failureSummary,
			steps: results,
		},
		exitCode: ok ? 0 : firstFailureExit ?? 2,
	};
}

interface ErrorReportEnvelope {
	type: "error";
	error: string;
	code: StableErrorCode;
	category: "usage" | "permission_or_environment" | "dss" | "internal";
	exitCode: number;
	hint?: string;
	projectKey?: string;
	requestId?: string;
	status?: number;
	retryable?: boolean;
	/** Failed job wait: the job id and final state, at the same top-level keys as a successful result. */
	jobId?: string;
	state?: string;
	details?: Record<string, unknown>;
}

/**
 * The job id and state of a failed job wait (or of `recipe create --build`'s
 * `build`), lifted to the envelope's top level so they are addressed the same
 * way as on success (`.jobId`, `.state`) even when `details.result` is truncated.
 */
function failedJobReceipt(result: unknown,): { jobId?: string; state?: string; } {
	const item = resultRecord(result,);
	const job = typeof item.jobId === "string" ? item : resultRecord(item.build,);
	return {
		...(typeof job.jobId === "string" ? { jobId: job.jobId, } : {}),
		...(typeof job.jobId === "string" && typeof job.state === "string" ? { state: job.state, } : {}),
	};
}

interface FailureSummary {
	failed: number;
	retryable: boolean;
	hasRetryableFailures: boolean;
	failureCodes: Array<{
		index: number;
		code: StableErrorCode;
		category: ErrorReportEnvelope["category"];
		exitCode: number;
		retryable: boolean;
	}>;
}

function summarizeFailureEnvelopes(
	failures: Array<{ index: number; error: ErrorReportEnvelope; }>,
): FailureSummary {
	const failureCodes = failures.map(({ index, error, },) => ({
		index,
		code: error.code,
		category: error.category,
		exitCode: error.exitCode,
		retryable: error.retryable === true,
	}),);
	return {
		failed: failures.length,
		retryable: failures.length > 0 && failureCodes.every((failure,) => failure.retryable,),
		hasRetryableFailures: failureCodes.some((failure,) => failure.retryable,),
		failureCodes,
	};
}

function summarizeCleanupFailures(failures: Array<Record<string, unknown>>,): FailureSummary {
	return summarizeFailureEnvelopes(failures.flatMap((failure,) => {
		const index = failure.index;
		const error = failure.error;
		return typeof index === "number"
				&& error !== null
				&& typeof error === "object"
				&& !Array.isArray(error,)
				&& (error as Record<string, unknown>).type === "error"
			? [{ index, error: error as ErrorReportEnvelope, },]
			: [];
	},),);
}

function rawFlagValue(argv: string[], flagName: string,): string | undefined {
	const longFlag = `--${flagName}`;
	for (let index = 0; index < argv.length; index++) {
		const arg = argv[index];
		if (arg === longFlag) {
			const next = argv[index + 1];
			return next && !next.startsWith("-",) ? next : undefined;
		}
		if (arg.startsWith(`${longFlag}=`,)) return arg.slice(longFlag.length + 1,);
	}
	return undefined;
}

function explicitProjectKey(argv: string[],): string | undefined {
	return rawFlagValue(argv, "project-key",) ?? rawFlagValue(argv, "project",);
}

function commandIsProjectScoped(
	resource: string | undefined,
	action: string | undefined,
): boolean {
	if (!resource) return false;
	return inferRequiresProject(resource, action ?? "",);
}

function rawCommandContext(): { resource?: string; action?: string; projectKey?: string; } {
	const argv = process.argv.slice(2,);
	const positionals = rawPositionals(argv,);
	const resource = currentCommandContext.resource ?? positionals[0];
	const action = currentCommandContext.action ?? positionals[1];
	const explicit = explicitProjectKey(argv,);
	const environmentProjectKey = ambientProjectKey();
	return {
		resource,
		action,
		projectKey: explicit
			?? (commandIsProjectScoped(resource, action,)
				? currentCommandContext.projectKey ?? environmentProjectKey
				: undefined),
	};
}

const SAFE_RESPONSE_METADATA_KEYS = [
	"requestId",
	"request_id",
	"errorId",
	"elapsedMs",
] as const;

function safeResponseMetadata(body: string,): Record<string, string | number | boolean> {
	try {
		const parsed: unknown = JSON.parse(body,);
		if (!parsed || typeof parsed !== "object" || Array.isArray(parsed,)) return {};
		const metadata: Record<string, string | number | boolean> = {};
		for (const key of SAFE_RESPONSE_METADATA_KEYS) {
			const value = (parsed as Record<string, unknown>)[key];
			if (
				(typeof value === "string" && value.length > 0)
				|| (typeof value === "number" && Number.isFinite(value,))
				|| typeof value === "boolean"
			) {
				metadata[key] = value;
			}
		}
		return metadata;
	} catch {
		return {};
	}
}

function requestIdFromBody(body: string,): string | undefined {
	const metadata = safeResponseMetadata(body,);
	for (const key of ["requestId", "request_id", "errorId",] as const) {
		const value = metadata[key];
		if (typeof value === "string") return value;
	}
	return undefined;
}

/** DSS diagnostic fields, in the resource layer's read order (detailedMessage → message → errorMessage). */
const DSS_DIAGNOSTIC_MESSAGE_FIELDS = ["detailedMessage", "message", "errorMessage",] as const;
const MAX_DSS_DIAGNOSTIC_LENGTH = 300;

/**
 * Credential material for redacting a server echo in an error report: the API
 * key, resolved through the same resolver every command uses (flag → env →
 * saved), and credential values from the command's JSON input, which DSS
 * error text can echo back.
 */
function cliSecretValues(): string[] {
	const inputCredentials = [...seenJsonInputCredentials(),];
	try {
		const { apiKey, } = resolveCredentials(parseArgs(process.argv.slice(2,),).flags,);
		return apiKey ? [apiKey, ...inputCredentials,] : inputCredentials;
	} catch {
		return inputCredentials;
	}
}

/**
 * Envelope details a DSS failure carries beyond the top-level fields: safe
 * response metadata (target, elapsed time), a truncated-body marker, and the
 * retry record only when a retry or timeout actually happened.
 */
function dssErrorDetails(err: DataikuError,): Record<string, unknown> {
	const { requestId: _requestId, request_id: _requestIdAlt, errorId: _errorId, ...metadata } =
		safeResponseMetadata(err.body,);
	return {
		...metadata,
		...(err.trustedTarget ? { target: err.trustedTarget, } : {}),
		...(err.trustedElapsedMs !== undefined ? { elapsedMs: err.trustedElapsedMs, } : {}),
		...(err.bodyTruncated ? { bodyTruncated: true, } : {}),
		...(err.retry && (err.retry.retries > 0 || err.retry.timedOut) ? { retry: err.retry, } : {}),
	};
}

/**
 * Bounded, sanitized server diagnostic: the DSS error text (`dssMessage`) and
 * Java error type (`dssErrorType`) the response body carried. Whitespace
 * collapses to one line, credential material is redacted, long text
 * truncates, and the raw body/stack never pass through.
 */
function dssDiagnosticDetails(err: DataikuError,): Record<string, string> {
	let secrets: string[] | undefined;
	const diagnostic = (value: unknown,): string | undefined => {
		if (typeof value !== "string" || value.trim() === "") return undefined;
		secrets ??= cliSecretValues();
		const sanitized = sanitizeSecrets(value.replace(/\s+/g, " ",).trim(), {
			sensitiveKeys: {},
			secrets,
			anyUrlScheme: true,
		},);
		return sanitized.length > MAX_DSS_DIAGNOSTIC_LENGTH
			? `${sanitized.slice(0, MAX_DSS_DIAGNOSTIC_LENGTH,)}…`
			: sanitized;
	};
	let parsed: unknown;
	try {
		parsed = JSON.parse(err.body,);
	} catch {
		// Plain-text or HTML bodies, and the client's own transport detail for
		// status 0, surface through the bounded summary.
		const dssMessage = err.body.trim() === "" ? undefined : diagnostic(err.summary,);
		return dssMessage === undefined ? {} : { dssMessage, };
	}
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed,)) return {};
	const record = parsed as Record<string, unknown>;
	let message: string | undefined;
	for (const field of DSS_DIAGNOSTIC_MESSAGE_FIELDS) {
		message = diagnostic(record[field],);
		if (message !== undefined) break;
	}
	const errorType = diagnostic(record["errorType"],);
	return {
		...(message !== undefined ? { dssMessage: message, } : {}),
		...(errorType !== undefined ? { dssErrorType: errorType, } : {}),
	};
}

function isAmbiguousMutationFailure(
	err: unknown,
	context: { resource?: string; action?: string; },
): err is DataikuError {
	if (!(err instanceof DataikuError)) return false;
	// DSS definitively refused the operation (e.g. the database rejected the SQL):
	// nothing took effect, so there is no outcome to verify.
	if (err.definiteFailure) return false;
	const method = err.retry?.method.toUpperCase();
	if (!method || method === "GET" || method === "HEAD") return false;
	if (err.status !== 0 && err.status < 500) return false;
	const entry = context.resource && context.action
		? cachedCommandRegistry(context.resource,)?.[context.action]
		: undefined;
	return entry?.sideEffect === "write" && entry.idempotency === "none";
}

const MAX_FAILURE_RESULT_BYTES = 64 * 1024;

function boundedFailureResult(result: unknown,): Record<string, unknown> {
	let serialized: string | undefined;
	try {
		serialized = JSON.stringify(result,);
	} catch {
		return { result: "[unserializable command result]", resultTruncated: true, };
	}
	if (
		serialized === undefined || Buffer.byteLength(serialized, "utf8",) <= MAX_FAILURE_RESULT_BYTES
	) {
		return { result, };
	}
	// A large traceback must not turn a retained scenario's only handle into
	// a fragment of JSON in resultPreview.
	const item = resultRecord(result,);
	const receipt: Record<string, unknown> = {};
	if (typeof item.scenarioId === "string" && typeof item.triggerRunId === "string") {
		for (const key of ["scenarioId", "triggerId", "triggerRunId", "runId", "outcome",]) {
			const value = item[key];
			if (typeof value === "string" && value.length <= 256) receipt[key] = value;
		}
		const status = resultRecord(item.cleanup,).status;
		if (status === "kept" || status === "deleted" || status === "failed") {
			receipt.cleanup = { status, };
		}
	}
	return {
		...(receipt.scenarioId ? { result: receipt, } : {}),
		resultPreview: Buffer.from(serialized, "utf8",).subarray(0, MAX_FAILURE_RESULT_BYTES,).toString(
			"utf8",
		),
		resultBytes: Buffer.byteLength(serialized, "utf8",),
		resultTruncated: true,
	};
}

function errorExitCode(err: unknown,): number {
	if (err instanceof CommandResultFailure) return err.exitCode;
	if (
		err instanceof ClientValidationError
		&& (err.code === "assertion_failed" || err.code === "long_running_failure")
	) return 4;
	if (
		err instanceof ClientValidationError
		&& (err.code === "ambiguous_outcome" || err.code === "internal_error")
	) return 2;
	// A permission/environment refusal is not a usage error (exit 1 is usage only).
	if (
		(err instanceof UsageError || err instanceof ClientValidationError)
		&& err.code === "target_absence_unverifiable"
	) return 2;
	if (err instanceof UsageError || err instanceof ClientValidationError) return 1;
	if (isAmbiguousMutationFailure(err, rawCommandContext(),)) return 2;
	if (err instanceof DataikuError) return err.category === "transient" ? 3 : 2;
	return 2;
}

function buildErrorReport(
	err: unknown,
	contextOverride?: { resource?: string; action?: string; projectKey?: string; },
): ErrorReportEnvelope {
	const context = contextOverride ?? rawCommandContext();
	// The envelope echoes only the resolved project; resource/action are known to the caller.
	const scope = context.projectKey ? { projectKey: context.projectKey, } : {};
	const exitCode = errorExitCode(err,);
	if (
		err instanceof ClientValidationError
		&& (err.code === "ambiguous_outcome" || err.code === "assertion_failed"
			|| err.code === "long_running_failure")
	) {
		// The DSS response behind an indeterminate outcome stays visible (status,
		// sanitized message), e.g. a 500 that names the conflicting project key.
		const cause = err.cause instanceof DataikuError ? err.cause : undefined;
		const diagnostics = cause ? dssDiagnosticDetails(cause,) : {};
		const details = { ...diagnostics, ...err.details, };
		return {
			type: "error",
			error: err.message,
			code: err.code,
			category: "dss",
			exitCode,
			...(cause ? { status: cause.status, } : {}),
			retryable: false,
			...(err.hint ? { hint: err.hint, } : {}),
			...(Object.keys(details,).length > 0 ? { details, } : {}),
			...scope,
		};
	}
	if (err instanceof UsageError || err instanceof ClientValidationError) {
		return {
			type: "error",
			error: err.message,
			code: err.code,
			category: err.code === "target_absence_unverifiable"
				? "permission_or_environment"
				: err.code === "internal_error"
				? "internal"
				: "usage",
			exitCode,
			...(err.code === "target_absence_unverifiable" ? { retryable: false, } : {}),
			...(err.hint ? { hint: err.hint, } : {}),
			...(err.details ? { details: err.details, } : {}),
			...scope,
		};
	}
	if (err instanceof CommandResultFailure) {
		return {
			type: "error",
			error: err.message,
			code: err.code,
			category: "dss",
			exitCode: err.exitCode,
			...failedJobReceipt(err.result,),
			details: boundedFailureResult(err.result,),
			...scope,
		};
	}
	if (isAmbiguousMutationFailure(err, context,)) {
		const method = err.retry?.method.toUpperCase() ?? "mutation";
		return {
			type: "error",
			error: `The ${method} request failed after dispatch; the mutation outcome is unknown.`,
			code: "ambiguous_outcome",
			category: "dss",
			exitCode: 2,
			hint: "Read the target state and verify whether the mutation took effect before retrying.",
			status: err.status,
			retryable: false,
			requestId: err.requestId ?? requestIdFromBody(err.body,),
			// The retry record proves how many times the mutation was dispatched.
			details: {
				idempotency: "none",
				...dssErrorDetails(err,),
				...dssDiagnosticDetails(err,),
				...err.details,
				...(err.retry ? { retry: err.retry, } : {}),
			},
			...scope,
		};
	}
	if (err instanceof DataikuError) {
		const { dssMessage, dssErrorType, } = dssDiagnosticDetails(err,);
		const details = {
			...dssErrorDetails(err,),
			...(dssErrorType ? { dssErrorType, } : {}),
			...err.details,
		};
		// Generic hints name what the command targeted. DSS answers 403 (not
		// 404) for a project that does not exist: "Failed to read project
		// permissions". A 403 about something else keeps the generic hint.
		const inProject = context.projectKey ? ` in project ${context.projectKey}` : "";
		const projectLevel = dssMessage === undefined || /\bproject\b/i.test(dssMessage,);
		const hint = err.retryHint === FORBIDDEN_HINT && context.projectKey && projectLevel
			? `Check that project ${context.projectKey} exists (\`dss project list\`) and that this API key may access it.`
			: err.retryHint === NOT_FOUND_HINT && context.resource
			? `Check the ${context.resource} identifier${inProject}${
				commandSyntaxTree(context.resource, "list",) ? ` (\`dss ${context.resource} list\`)` : ""
			}.`
			: err.retryHint;
		return {
			type: "error",
			error: dssMessage ? `${err.safeMessage}: ${dssMessage}` : err.safeMessage,
			code: dataikuErrorCode(err.category,),
			category: "dss",
			exitCode,
			hint,
			status: err.status,
			retryable: err.retryable,
			requestId: err.requestId ?? requestIdFromBody(err.body,),
			...(Object.keys(details,).length > 0 ? { details, } : {}),
			...scope,
		};
	}
	const message = err instanceof Error ? err.message : String(err,);
	return {
		type: "error",
		error: message,
		code: "internal_error",
		category: "internal",
		exitCode,
		...scope,
	};
}
function writeErrorReport(err: unknown,): void {
	flushCliWarnings();
	process.stdout.write(stdoutJson(buildErrorReport(err,),),);
}
/** Only ambiguous mutation failures require full contract metadata. */
function errorReportNeedsCommandRuntime(err: unknown,): boolean {
	if (contract || !(err instanceof DataikuError)) return false;
	const method = err.retry?.method.toUpperCase();
	return !!method && method !== "GET" && method !== "HEAD"
		&& (err.status === 0 || err.status >= 500);
}

/** Whether the command's own usage declares `--output`: its handler owns the flag. */
function declaresOutputFlag(resource: string, action: string | undefined,): boolean {
	const tree = commandSyntaxTree(resource, action ?? "run",);
	return tree !== undefined && syntaxHasFlag(tree, "output",);
}

/**
 * The global `--output PATH` of a command that does not declare the flag. It is
 * removed from `flags` so no handler mistakes it for its own, and a blank path
 * fails before anything runs.
 */
function takeGlobalOutputPath(
	flags: Record<string, string | boolean>,
	declared: boolean,
): string | undefined {
	const value = flags["output"];
	if (value === undefined || declared) return undefined;
	delete flags["output"];
	if (typeof value !== "string" || value.trim().length === 0) {
		throw new UsageError(
			"--output requires a non-empty PATH.",
			"invalid_flag_value",
			"Pass --output PATH to write the JSON result to a file.",
			{ flag: "--output", },
		);
	}
	return value;
}
// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
	loadEnvFile();
	const { positional, flags, } = parseArgs(process.argv.slice(2,),);
	if (flags["help"] === true) {
		await loadCommandRuntime();
		await writeCommandResult(scopedHelp(positional,),);
		return;
	}
	const fieldsFlag = flags["fields"];
	if (typeof fieldsFlag === "string") {
		const selected = fieldsFlag.split(",",).map((field,) => field.trim(),).filter((field,) =>
			field.length > 0,
		);
		if (selected.length > 0) {
			const commandsRunProjection = positional[0] === "commands" && positional[1] === "run";
			if (!commandsRunProjection) setOutputFieldProjection(selected,);
		}
	}

	if (flags["version"] === true) {
		setOutputFile(takeGlobalOutputPath(flags, false,),);
		await writeCommandResult(cliVersionResult(),);
		return;
	}

	if (positional.length === 0) throw noCommandError();

	const resource = positional[0];
	Object.assign(currentCommandContext, {
		resource,
		action: positional[1],
		projectKey: typeof flags["project-key"] === "string"
			? flags["project-key"]
			: ambientProjectKey(),
	},);
	setOutputFile(takeGlobalOutputPath(flags, declaresOutputFlag(resource, positional[1],),),);
	const requestTimeoutMs = num(flags["request-timeout"], "--request-timeout",);
	const retryMaxAttempts = num(flags["retries"], "--retries",);

	// Validate before offline planning or any client can dispatch a write. Node
	// clamps out-of-range timer delays to 1 ms, not to the maximum delay.
	if (
		requestTimeoutMs !== undefined
		&& (!Number.isInteger(requestTimeoutMs,) || requestTimeoutMs < 1
			|| requestTimeoutMs > 2_147_483_647)
	) {
		throw new UsageError(
			"--request-timeout must be a positive integer no greater than 2147483647 ms.",
			"invalid_flag_value",
		);
	}
	if (
		retryMaxAttempts !== undefined
		&& (!Number.isSafeInteger(retryMaxAttempts,) || retryMaxAttempts < 0)
	) {
		throw new UsageError("--retries must be a non-negative integer.", "invalid_flag_value",);
	}

	const metaCommand = await runMetaCommand(resource, positional[1], flags,);
	if (metaCommand) {
		await writeCommandResult(metaCommand.result,);
		if (metaCommand.exitCode !== 0) process.exitCode = metaCommand.exitCode;
		return;
	}

	// Resource and action recovery require only this resource's definitions.
	if (!RESOURCE_NAMES.includes(resource,)) throw unknownResourceError(resource, positional[1],);
	const resourceActions = commands[resource];
	if (positional.length === 1) {
		throw missingActionError(
			resource,
			Object.keys(resourceActions,),
			`dss ${resource} <action> [args...]`,
		);
	}

	const action = positional[1];
	currentCommandContext.action = action;
	const actionMeta = resourceActions[action];
	if (!actionMeta) throw unknownActionError(resource, action, Object.keys(resourceActions,),);
	await loadCommandRuntime();
	const args = positional.slice(2,);
	validateCommandInvocation(resource, action, actionMeta, args, flags,);
	if (executionMode(flags,).plan) {
		const plan = (await loadPlanBuilders()).buildMutationPlan(
			resource,
			action,
			actionMeta,
			args,
			flags,
		);
		await writeCommandResult(plan,);
		return;
	}
	if (actionMeta.localHandler) {
		const result = await actionMeta.localHandler(args, flags,);
		const failureExitCode = commandFailureExitCode(result,);
		if (failureExitCode !== undefined) throw new CommandResultFailure(result, failureExitCode,);
		await writeCommandResult(result,);
		return;
	}

	const { url, apiKey, projectKey, tlsRejectUnauthorized, caCertPath, } = resolveCredentials(flags,);
	currentCommandContext.projectKey = projectKey;

	if (!url) {
		throw new UsageError(
			"Missing Dataiku URL.",
			"missing_required_flag",
			"Set DATAIKU_URL or pass --url.",
			{ requiredFlags: ["url",], env: ["DATAIKU_URL",], },
		);
	}
	if (!apiKey) {
		throw new UsageError(
			"Missing API key.",
			"missing_required_flag",
			"Set DATAIKU_API_KEY or pass --api-key.",
			{ requiredFlags: ["api-key",], env: ["DATAIKU_API_KEY",], },
		);
	}

	const { DataikuClient, } = await import("./client.js");
	const client = new DataikuClient({
		url,
		apiKey,
		projectKey,
		verbose: flags["verbose"] === true,
		requestTimeoutMs,
		retryMaxAttempts,
		tlsRejectUnauthorized,
		caCertPath,
	},);

	assertCleanupLedgerSupported(resource, action, flags,);
	const cleanupProjectBinding = await preflightCleanupLedgerForFlags(
		client,
		flags,
		resource,
		action,
		projectKey,
	);
	const handled = await actionMeta.handler(client, args, flags, [apiKey,],);
	const result = shapeCommandResult(resource, action, handled, flags,);
	await recordCleanupLedgerEntry(
		client,
		resource,
		action,
		args,
		flags,
		result,
		projectKey,
		cleanupProjectBinding,
	);
	const failureExitCode = commandFailureExitCode(result,);
	if (failureExitCode !== undefined) throw new CommandResultFailure(result, failureExitCode,);
	await writeCommandResult(result,);
}

main().catch(async (err: unknown,) => {
	let failure = err;
	// A failed result (e.g. a failed job) is still the command's result: with a
	// global --output it goes to the file and the exit code stays the failure's.
	if (err instanceof CommandResultFailure && outputFileActive()) {
		try {
			await writeCommandResult(err.result,);
			process.exitCode = err.exitCode;
			return;
		} catch (writeError) {
			failure = writeError;
		}
	}
	if (errorReportNeedsCommandRuntime(failure,)) await loadCommandRuntime();
	writeErrorReport(failure,);
	process.exitCode = errorExitCode(failure,);
},);
