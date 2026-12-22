import type { DataikuClient, } from "../../client.js";
import { ClientValidationError, DataikuError, } from "../../errors.js";
import {
	type AppTileOperation,
	parseAppTileEdit,
	parseAppTileExpectHash,
} from "../../resources/app-tiles.js";
import type { FutureWaitResult, } from "../../schemas.js";
import { projectIncarnationHash, } from "../../utils/project-incarnation.js";
import { asRecord, } from "../../utils/records.js";
import {
	jsonInput,
	num,
	parseBooleanOption,
	requiredJsonInput,
	requiredStringFlag,
	stringField,
} from "../coerce.js";
import { executionMode, } from "../flags.js";
import {
	appPermissionsHash,
	appPermissionsVerificationError,
	assertAppPermissionsSnapshotBinding,
	buildAppPermissionsSnapshot,
	diffAppPermissions,
	readAppPermissionsSnapshot,
	readAppPermissionsSnapshotKey,
	writeAppPermissionsSnapshot,
} from "../helpers/app-permissions.js";
import {
	createSuccessorInstance,
	futureTargetIdentity,
	generatedInstanceKey,
	isDefinitiveRejection,
	preflightSuccessorInstance,
	requireAbsentProjectTarget,
	safeErrorSummary,
	verifyAppInstance,
	VISUAL_UI_GATE,
} from "../helpers/app-successor.js";
import { CommandResultFailure, } from "../output.js";
import { isCommandSafeId, } from "../result-shapes.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandDefinition, CommandMeta, } from "../types.js";
import { requireArgs, requireNoArgs, UsageError, } from "../usage.js";

const CREATE_INSTANCE_USAGE = commandUsage("app", "create-instance",);
const MANIFEST_VERSION_USAGE = commandUsage("app", "manifest-version",);
const MANIFEST_SNAPSHOT_USAGE = commandUsage("app", "manifest-snapshot",);
const SET_MANIFEST_VERSION_USAGE = commandUsage("app", "set-manifest-version",);
const CREATE_SUCCESSOR_USAGE = commandUsage("app", "create-successor-instance",);
const SUCCESSOR_PREFLIGHT_USAGE = commandUsage("app", "successor-preflight",);
const VERIFY_INSTANCE_USAGE = commandUsage("app", "verify-instance",);
const DELETE_INSTANCE_USAGE = commandUsage("app", "delete-instance",);
const CREATE_INSTANCE_INDETERMINATE_REMEDIATION =
	`DSS may have accepted the creation, but no future ID or project incarnation authorizes cleanup. Inspect \`${
		commandUsage("app", "instances",)
	}\` and DSS task history; delete only after creation is known terminal and the target identity is verified.`;
const CREATE_INSTANCE_REJECTED_REMEDIATION =
	"DSS refused the creation request, so no instance project was created: fix the reported problem and retry. If the target key itself is the problem, rerun create-instance with targetProjectKey omitted to generate a fresh random key (the generated key is a new key, never the rejected one).";
const DELETE_INSTANCE_FUTURE_REMEDIATION =
	"The supplied creation future could not authorize deletion. Inspect that future and the target project, then retry only with a future whose terminal result reports this project.";
const DELETE_INSTANCE_UNCONFIRMED_REMEDIATION =
	"Creation may still be running and DSS returned no future ID. Inspect the app's instances and wait until creation is known terminal before running delete-instance without --unconfirmed-creation.";
const DELETE_INSTANCE_DELETE_REMEDIATION =
	"Future safety checks passed, but the project DELETE outcome is unresolved. Inspect the target project; if it still exists, retry delete-instance.";
const DELETE_INSTANCE_TARGET_VALIDATION_REMEDIATION =
	"Deletion was not attempted: validating the target project failed before any DELETE request, so no project was deleted by this command. Fix the reported problem and retry.";

/**
 * Only a DataikuError whose retry metadata names the DELETE method proves the
 * DELETE request was issued: pre-delete manifest/details GET failures and
 * client-side validation errors carry retry.method "GET" (or none), which
 * means the deletion itself was never attempted.
 */
function deleteAttemptedBy(error: unknown,): boolean {
	return error instanceof DataikuError && error.retry?.method === "DELETE";
}

function deleteFailureClassification(error: unknown,): {
	deletePerformed: boolean | null;
	remediation: string;
} {
	if (deleteAttemptedBy(error,)) {
		return error instanceof ClientValidationError || isDefinitiveRejection(error,)
			? { deletePerformed: false, remediation: DELETE_INSTANCE_DELETE_REMEDIATION, }
			: { deletePerformed: null, remediation: DELETE_INSTANCE_DELETE_REMEDIATION, };
	}
	return {
		deletePerformed: false,
		remediation: DELETE_INSTANCE_TARGET_VALIDATION_REMEDIATION,
	};
}

async function requireProjectIncarnationHash(
	client: DataikuClient,
	projectKey: string,
): Promise<string> {
	const details = await client.projects.get(projectKey,);
	const hash = projectIncarnationHash(projectKey, details,);
	if (hash) return hash;
	throw new ClientValidationError(
		`DSS did not return creationTag identity for project ${projectKey}.`,
		"validation_failed",
		"Refusing an incarnation-sensitive operation because project-key reuse cannot be excluded.",
		{ projectKey, },
	);
}

async function assertProjectIncarnationHash(
	client: DataikuClient,
	projectKey: string,
	expected: string,
): Promise<void> {
	const current = await requireProjectIncarnationHash(client, projectKey,);
	if (current === expected) return;
	throw new ClientValidationError(
		`Project ${projectKey} is not the same project incarnation recorded for this operation.`,
		"validation_failed",
		"Refusing to continue after project-key reuse. Re-read the current project and retry only with an artifact captured from that incarnation.",
		{ projectKey, expectedProjectIncarnationHash: expected, currentProjectIncarnationHash: current, },
	);
}

/**
 * Optional caller-chosen successor key. Absent selects generated-key mode: the
 * key is generated exactly once during apply (never during plan, preflight or
 * dry-run) and no absence probe runs. A present-but-empty value is an input
 * error, never a silent fallback to a generated key.
 */
function optionalSuccessorTarget(
	flags: Record<string, string | boolean>,
	usage: string,
): string | undefined {
	const value = flags["to"];
	if (value === undefined) return undefined;
	if (typeof value !== "string" || value.trim().length === 0) {
		throw new UsageError(
			"--to must not be empty when supplied; omit --to entirely to create the successor with a generated key.",
			"validation_failed",
			`Usage: ${usage}`,
		);
	}
	return value.trim();
}

export function appTileInputFromFlags(
	operation: AppTileOperation,
	flags: Record<string, string | boolean>,
) {
	const usage = commandUsage("app", `tile-${operation}`,);
	const expectHash = parseAppTileExpectHash(requiredStringFlag(flags, "expect-hash", usage,),);
	const edit = parseAppTileEdit(
		operation,
		requiredJsonInput(
			flags,
			`--data, --data-file, or --stdin is required (tile edit JSON). Usage: ${usage}`,
		),
	);
	return { expectHash, edit, };
}

const TILE_INDEX = { type: "integer", minimum: 0, maximum: Number.MAX_SAFE_INTEGER, };
const TILE_TYPE = { type: "string", pattern: "^\\S(?:[\\s\\S]*\\S)?$", };
const NONBLANK = { type: "string", pattern: "\\S", };
const WORKFLOW_TILE_FIELDS = {
	SCENARIO_RUN: { scenarioId: NONBLANK, },
	DOWNLOAD_MANAGED_FOLDER_FILE: { folderId: NONBLANK, itemPath: NONBLANK, },
	PROJECT_VARIABLES_EDIT: {
		params: {
			type: "array",
			minItems: 1,
			items: { type: "object", required: ["name",], properties: { name: NONBLANK, }, },
		},
	},
};

function workflowTileConditions(partial: boolean,) {
	return Object.entries(WORKFLOW_TILE_FIELDS,).map(([type, properties,],) => ({
		anyOf: [
			{ not: { required: ["type",], properties: { type: { const: type, }, }, }, },
			{ properties, ...(partial ? {} : { required: Object.keys(properties,), }), },
		],
	}),);
}

function tileCommand(
	operation: AppTileOperation,
	description: string,
	exampleInput: Record<string, unknown>,
	properties: Record<string, unknown> = {},
): CommandDefinition {
	const hash = "480039fce035bfcd98740cb4fd9e67763b8ba68cac43d16a6e25bd9abb7548e8";
	return {
		handler: async (c, a, f,) => {
			requireNoArgs(a, commandUsage("app", `tile-${operation}`,),);
			const { expectHash, edit, } = appTileInputFromFlags(operation, f,);
			const options = { expectHash, dryRun: executionMode(f,).dryRun, };
			const projectKey = f["project-key"] as string | undefined;
			const apps = c.applications;
			const result = await (edit.operation === "add"
				? apps.addAppTile(edit.input, options, projectKey,)
				: edit.operation === "update"
				? apps.updateAppTile(edit.input, options, projectKey,)
				: edit.operation === "move"
				? apps.moveAppTile(edit.input, options, projectKey,)
				: apps.removeAppTile(edit.input, options, projectKey,));
			if (result.outcome === "indeterminate") {
				throw new CommandResultFailure(result, 2, "ambiguous_outcome",);
			}
			return result;
		},
		description:
			`${description} Zero-based indices. Take both the indices and manifestHash from app manifest-snapshot (non-atomic guard). --dry-run shows the live diff without writing.`,
		examples: [
			`dss app tile-${operation} --data '${
				JSON.stringify(exampleInput,)
			}' --expect-hash ${hash} --project-key MYAPP_TEMPLATE`,
		],
		payloadSchema: {
			stdin: true,
			dataFlag: true,
			dataFileFlag: true,
			jsonShape: "object",
			jsonSchema: {
				type: "object",
				additionalProperties: false,
				required: operation === "add"
					? ["section", "tile",]
					: ["section", "index", ...Object.keys(properties,),],
				properties: { section: TILE_INDEX, index: TILE_INDEX, ...properties, },
			},
		},
	};
}

export const appCommands: Record<string, CommandMeta> = withUsage("app", {
	list: {
		handler: (c,) => c.applications.listApps(),
		description: "List all Dataiku App templates.",
		examples: ["dss app list",],
	},
	manifest: {
		handler: (c, a,) => {
			requireArgs(a, 1, commandUsage("app", "manifest",),);
			return c.applications.getAppManifest(a[0],);
		},
		description: "Get the manifest of a Dataiku App template.",
		examples: ["dss app manifest my-app",],
	},
	instances: {
		handler: (c, a,) => {
			requireArgs(a, 1, commandUsage("app", "instances",),);
			return c.applications.listInstances(a[0],);
		},
		description: "List instances created from a Dataiku App template.",
		examples: ["dss app instances my-app",],
	},
	"manifest-version": {
		handler: (c, a, f,) => {
			requireNoArgs(a, MANIFEST_VERSION_USAGE,);
			return c.applications.getManifestVersion(f["project-key"] as string | undefined,);
		},
		description:
			"Read the app-manifest version of a Dataiku App template or app-instance project: the raw persisted string only, never a synthesized default.",
		examples: ["dss app manifest-version --project-key MYAPP_TEMPLATE",],
	},
	"manifest-snapshot": {
		handler: (c, a, f,) => {
			requireNoArgs(a, MANIFEST_SNAPSHOT_USAGE,);
			return c.applications.getManifestSnapshot(f["project-key"] as string | undefined,);
		},
		description:
			"Read a Dataiku App template or app-instance manifest and its matching hash, app ID and version state together. Use --output to keep the document off stdout.",
		examples: ["dss app manifest-snapshot --project-key MYAPP_TEMPLATE --output snapshot.json",],
	},
	"verify-instance": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, VERIFY_INSTANCE_USAGE,);
			const projectKey = requiredStringFlag(f, "project-key", VERIFY_INSTANCE_USAGE,);
			const result = await verifyAppInstance(
				c,
				a[0],
				projectKey,
				f["expect-version"] as string | undefined,
			);
			if (!result.valid) {
				throw new UsageError(
					"App instance failed required API checks.",
					"validation_failed",
					"Fix the failing checks, or create a new successor instance from the current template version.",
					{ result: { ...result, requiredExternalGates: [VISUAL_UI_GATE,], }, },
				);
			}
			return {
				...result,
				status: "API_VERIFIED_UI_PENDING",
				apiReady: true,
				uiPublicationVerified: false,
				requiredExternalGates: [VISUAL_UI_GATE,],
			};
		},
		description:
			"Read-only API readiness check for an app instance: project type, registration under the app, authoritative raw manifest version, and manifest reference validation. The visual UI remains an explicit external SSO gate.",
		examples: [
			"dss app verify-instance my-app --project-key RELEASE_INSTANCE",
			"dss app verify-instance my-app --project-key RELEASE_INSTANCE --expect-version 2.0.0",
		],
	},
	"create-instance": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, CREATE_INSTANCE_USAGE,);
			const body = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (instance creation payload).",
			);
			let requestedProjectKey: string;
			if (body["targetProjectKey"] === undefined) {
				// Designer-friendly generated mode, mirroring the official Python
				// client and the successor command's generated mode: one shared
				// generator produces a random APP_ key (122 random bits of
				// UUIDv4 hex, collisions negligible) that is POSTed as the
				// authoritative targetProjectKey. No absent-project probe runs
				// for a generated key, and errors never retry or fall back to
				// an alternate key.
				requestedProjectKey = generatedInstanceKey();
				// Official key-as-name convenience: the display name defaults to
				// the generated key when no targetProjectName is supplied.
				if (body["targetProjectName"] === undefined) {
					body.targetProjectName = requestedProjectKey;
				}
			} else {
				// Explicit keys keep the strict caller-chosen-key contract: the
				// payload value must be a non-empty string, and the target must
				// be proven absent before the POST.
				const explicitKey = stringField(body, ["targetProjectKey",],)?.trim();
				if (!explicitKey) {
					throw new UsageError(
						"Instance creation payload must include a non-empty targetProjectKey.",
						"validation_failed",
						`Usage: ${CREATE_INSTANCE_USAGE}`,
					);
				}
				requestedProjectKey = explicitKey;
				await requireAbsentProjectTarget(c, requestedProjectKey, "targetProjectKey", {
					appId: a[0],
				},);
			}
			body.targetProjectKey = requestedProjectKey;
			let created: unknown;
			try {
				created = await c.applications.createInstance(a[0], body,);
			} catch (error) {
				// A definitive rejection proves nothing was created; anything else
				// (5xx, retryable 4xx, transport failure) leaves the outcome
				// unknown. Without a returned future ID or verified incarnation,
				// cleanup cannot be authorized.
				const rejected = isDefinitiveRejection(error,);
				return {
					success: false,
					state: rejected ? "CREATE_FAILED" : "INDETERMINATE",
					elapsedMs: 0,
					pollCount: 0,
					projectKey: requestedProjectKey,
					outcome: rejected ? "rejected" : "indeterminate",
					creationPostAttempted: true,
					cleanupEligible: false,
					recoveryCommands: rejected ? [] : [`dss app instances ${a[0]}`,],
					remediation: rejected
						? CREATE_INSTANCE_REJECTED_REMEDIATION
						: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
					...safeErrorSummary(error,),
				};
			}
			const instance = asRecord(created,);
			if (!instance) {
				return {
					success: false,
					state: "INDETERMINATE",
					elapsedMs: 0,
					pollCount: 0,
					projectKey: requestedProjectKey,
					outcome: "indeterminate",
					creationPostAttempted: true,
					cleanupEligible: false,
					responseKind: created === undefined
						? "empty"
						: created === null
						? "null"
						: Array.isArray(created,)
						? "array"
						: "scalar",
					error: "DSS accepted instance creation without returning a structured creation state.",
					remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
					recoveryCommands: [`dss app instances ${a[0]}`,],
				};
			}
			// The create endpoint's `jobId` is a DSS future ID (the official client wraps it in
			// DSSFuture), not a project Flow job ID.
			const jobId = stringField(instance, ["jobId",],);
			// The requested key stays authoritative: a response that names a
			// different project fails instead of redirecting output or cleanup.
			const echoedTarget = stringField(instance, ["targetProjectKey", "projectKey",],)?.trim();
			if (echoedTarget !== undefined && echoedTarget !== requestedProjectKey) {
				return {
					success: false,
					state: "VERIFICATION_FAILED",
					elapsedMs: 0,
					pollCount: 0,
					projectKey: requestedProjectKey,
					instance,
					...(jobId !== undefined ? { futureId: jobId, jobId, } : {}),
					cleanupEligible: jobId !== undefined,
					error: "DSS named a different target project in the creation response.",
					expected: { projectKey: requestedProjectKey, },
					actual: { projectKey: echoedTarget, },
					remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
				};
			}
			if (instance["hasResult"] === true) {
				const futureTarget = futureTargetIdentity(instance.result,);
				if (futureTarget !== null && futureTarget.projectKey !== requestedProjectKey) {
					return {
						success: false,
						state: "VERIFICATION_FAILED",
						elapsedMs: 0,
						pollCount: 0,
						projectKey: requestedProjectKey,
						instance,
						...(jobId !== undefined ? { futureId: jobId, jobId, } : {}),
						cleanupEligible: true,
						error: "The instance-creation future named a different target project.",
						expected: { projectKey: requestedProjectKey, },
						actual: {
							projectKey: futureTarget.projectKey,
							field: futureTarget.field,
						},
						remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
					};
				}
				let projectIncarnation: string;
				try {
					projectIncarnation = await requireProjectIncarnationHash(c, requestedProjectKey,);
				} catch (error) {
					return {
						success: false,
						state: "INCARNATION_UNVERIFIED",
						hasResult: true,
						elapsedMs: 0,
						pollCount: 0,
						projectKey: requestedProjectKey,
						instance,
						...(jobId !== undefined ? { futureId: jobId, jobId, } : {}),
						...(futureTarget?.projectKey === requestedProjectKey
							? { futureTargetVerified: true, }
							: {}),
						cleanupEligible: true,
						remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
						...safeErrorSummary(error,),
					};
				}
				// Inline completion: the future answered with the POST itself, so
				// there is nothing to poll and no live future left to clean up.
				return {
					success: true,
					state: "DONE",
					hasResult: true,
					elapsedMs: 0,
					pollCount: 0,
					projectKey: requestedProjectKey,
					instance,
					projectIncarnationHash: projectIncarnation,
					...(jobId !== undefined ? { futureId: jobId, jobId, } : {}),
					...(futureTarget?.projectKey === requestedProjectKey
						? { futureTargetVerified: true, }
						: {}),
				};
			}
			if (f["wait"] !== true) {
				return {
					projectKey: requestedProjectKey,
					instance,
					...(jobId !== undefined ? { futureId: jobId, jobId, } : {}),
				};
			}
			if (!jobId) {
				return {
					success: false,
					state: "INDETERMINATE",
					elapsedMs: 0,
					pollCount: 0,
					projectKey: requestedProjectKey,
					instance,
					outcome: "indeterminate",
					creationPostAttempted: true,
					cleanupEligible: false,
					error:
						"DSS returned no instance-creation future ID. The instance may still have been created; inspect app instances before any recovery action.",
					remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
					recoveryCommands: [`dss app instances ${a[0]}`,],
				};
			}
			let waited: FutureWaitResult;
			try {
				waited = await c.futures.wait(jobId, {
					pollIntervalMs: num(f["poll-interval"], "--poll-interval",),
					timeoutMs: num(f["timeout"], "--timeout",),
				},);
			} catch (error) {
				return {
					success: false,
					state: "WAIT_FAILED",
					elapsedMs: 0,
					pollCount: 0,
					projectKey: requestedProjectKey,
					instance,
					jobId,
					cleanupEligible: true,
					recoveryCommands: [
						...(isCommandSafeId(jobId,) ? [`dss future wait ${jobId}`,] : []),
						`dss app instances ${a[0]}`,
					],
					remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
					...safeErrorSummary(error,),
				};
			}
			const waitedTarget = futureTargetIdentity(waited.result,);
			if (waitedTarget !== null && waitedTarget.projectKey !== requestedProjectKey) {
				return {
					...waited,
					success: false,
					state: "VERIFICATION_FAILED",
					projectKey: requestedProjectKey,
					instance,
					jobId,
					cleanupEligible: true,
					error: "The instance-creation future named a different target project.",
					expected: { projectKey: requestedProjectKey, },
					actual: {
						projectKey: waitedTarget.projectKey,
						field: waitedTarget.field,
					},
					remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
				};
			}
			let projectIncarnation: string | undefined;
			if (waited.success) {
				try {
					projectIncarnation = await requireProjectIncarnationHash(c, requestedProjectKey,);
				} catch (error) {
					return {
						...waited,
						success: false,
						state: "INCARNATION_UNVERIFIED",
						projectKey: requestedProjectKey,
						instance,
						jobId,
						...(waitedTarget?.projectKey === requestedProjectKey
							? { futureTargetVerified: true, }
							: {}),
						cleanupEligible: true,
						remediation: CREATE_INSTANCE_INDETERMINATE_REMEDIATION,
						...safeErrorSummary(error,),
					};
				}
			}
			return {
				...waited,
				instance,
				jobId,
				projectKey: requestedProjectKey,
				...(projectIncarnation !== undefined
					? { projectIncarnationHash: projectIncarnation, }
					: {}),
				...(waitedTarget?.projectKey === requestedProjectKey
					? { futureTargetVerified: true, }
					: {}),
			};
		},
		description:
			"Create an app instance from a Dataiku App template, optionally waiting for the creation future. Omit targetProjectKey to generate a random APP_ key (the default display name); explicit keys are trimmed and must be absent.",
		examples: [
			'dss app create-instance my-app --data \'{"targetProjectKey":"NEWPROJ"}\'',
			'dss app create-instance my-app --data \'{"targetProjectKey":"NEWPROJ"}\' --wait --timeout 120000 --poll-interval 2000',
			"dss app create-instance my-app --data '{}' --wait",
		],
	},
	"successor-preflight": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, SUCCESSOR_PREFLIGHT_USAGE,);
			const to = optionalSuccessorTarget(f, SUCCESSOR_PREFLIGHT_USAGE,);
			return preflightSuccessorInstance(c, {
				appId: a[0],
				from: requiredStringFlag(f, "from", SUCCESSOR_PREFLIGHT_USAGE,),
				...(to !== undefined ? { to, } : {}),
				...(f["name"] !== undefined ? { name: f["name"] as string, } : {}),
				copyPermissions: parseBooleanOption(f["copy-permissions"], "--copy-permissions",) ?? false,
				dryRun: true,
			}, SUCCESSOR_PREFLIGHT_USAGE,);
		},
		description:
			"Run every read-only successor gate before changing the template version: validate the template, verify the predecessor, prove an explicit --to target absent, and optionally snapshot the predecessor ACL. Omit --to to preflight generated-key mode, where no target exists yet and nothing is probed or allocated.",
		examples: [
			"dss app successor-preflight my-app --from OLD_INSTANCE --to NEW_INSTANCE",
			"dss app successor-preflight my-app --from OLD_INSTANCE --to NEW_INSTANCE --copy-permissions",
			"dss app successor-preflight my-app --from OLD_INSTANCE",
		],
	},
	"create-successor-instance": {
		handler: async (c, a, f,) => {
			requireArgs(a, 1, CREATE_SUCCESSOR_USAGE,);
			const to = optionalSuccessorTarget(f, CREATE_SUCCESSOR_USAGE,);
			return createSuccessorInstance(c, {
				appId: a[0],
				from: requiredStringFlag(f, "from", CREATE_SUCCESSOR_USAGE,),
				...(to !== undefined ? { to, } : {}),
				...(f["name"] !== undefined ? { name: f["name"] as string, } : {}),
				copyPermissions: parseBooleanOption(f["copy-permissions"], "--copy-permissions",) ?? false,
				dryRun: executionMode(f,).dryRun,
				timeoutMs: num(f["timeout"], "--timeout",),
				pollIntervalMs: num(f["poll-interval"], "--poll-interval",),
			}, CREATE_SUCCESSOR_USAGE,);
		},
		description:
			"Create a new app instance from the current template version alongside an existing instance. An explicit --to keeps the strict caller-chosen-key contract (proven absent before the single POST); omit --to to generate the successor key once during apply and let the terminal future name it. The predecessor is never modified and is retired separately and deliberately; the creation future is always awaited.",
		examples: [
			"dss app create-successor-instance my-app --from OLD_INSTANCE --to NEW_INSTANCE",
			'dss app create-successor-instance my-app --from OLD_INSTANCE --to NEW_INSTANCE --name "Release 2" --copy-permissions',
			"dss app create-successor-instance my-app --from OLD_INSTANCE",
		],
	},
	"instance-manifest": {
		handler: (c, a, f,) => {
			requireNoArgs(a, commandUsage("app", "instance-manifest",),);
			return c.applications.getInstanceManifest(f["project-key"] as string | undefined,);
		},
		description: "Get the app manifest of a Dataiku App template or app-instance project.",
		examples: ["dss app instance-manifest --project-key MYINSTANCE",],
	},
	"save-instance-manifest": {
		handler: async (c, a, f,) => {
			requireNoArgs(
				a,
				commandUsage("app", "save-instance-manifest",),
			);
			const manifest = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (manifest JSON).",
			);
			const expectHash = f["expect-hash"] as string | undefined;
			if (
				expectHash !== undefined
				&& (typeof expectHash !== "string" || !/^[0-9a-fA-F]{64}$/.test(expectHash,))
			) {
				throw new ClientValidationError(
					"Expected manifest hash must be a 64-character SHA-256 hex digest.",
					"validation_failed",
					"Use the manifestHash value returned by `dss app manifest-snapshot` or `dss app manifest-version`.",
					{ projectKey: f["project-key"] ?? null, },
				);
			}
			const result = await c.applications.saveTemplateManifest(manifest, {
				...(expectHash !== undefined ? { expectHash, } : {}),
				dryRun: executionMode(f,).dryRun,
			}, f["project-key"] as string | undefined,);
			if (result.outcome === "indeterminate") {
				// The single PUT may or may not have landed and is never replayed.
				throw new CommandResultFailure(result, 2, "ambiguous_outcome",);
			}
			return result;
		},
		description:
			"Save the full app manifest of a Dataiku App template (classic app-instance manifests are read-only). Validate homepage references, then perform at most one unconditional PUT with readback verification. Use --expect-hash from manifest-snapshot for non-atomic stale-read protection. --dry-run returns the live diff and reference checks without writing.",
		examples: [
			"dss app save-instance-manifest --data-file manifest.json --project-key MYAPP_TEMPLATE --dry-run",
			"dss app save-instance-manifest --data-file manifest.json --project-key MYAPP_TEMPLATE --expect-hash 480039fce035bfcd98740cb4fd9e67763b8ba68cac43d16a6e25bd9abb7548e8",
		],
	},
	"tile-add": tileCommand(
		"add",
		"Insert a native app homepage tile. Omit index to append; section equal to the section count creates a final section. See the input schema for workflow tile references.",
		{
			section: 0,
			tile: { type: "SCENARIO_RUN", scenarioId: "BUILD_REPORT", buttonText: "Build report", },
		},
		{
			tile: {
				type: "object",
				required: ["type",],
				properties: { type: TILE_TYPE, },
				allOf: workflowTileConditions(false,),
			},
		},
	),
	"tile-update": tileCommand(
		"update",
		"Patch one app homepage tile. Supplied fields replace whole values; the tile type, omitted fields, and other tiles stay intact.",
		{ section: 0, index: 0, patch: { buttonText: "Build report", }, },
		{
			patch: {
				type: "object",
				minProperties: 1,
				properties: { type: TILE_TYPE, },
				propertyNames: { not: { const: "__proto__", }, },
				allOf: workflowTileConditions(true,),
			},
		},
	),
	"tile-move": tileCommand(
		"move",
		"Move an app homepage tile within or across existing sections. toSection and toIndex specify its final position.",
		{ section: 0, index: 0, toSection: 1, toIndex: 0, },
		{ toSection: TILE_INDEX, toIndex: TILE_INDEX, },
	),
	"tile-remove": tileCommand(
		"remove",
		"Remove one app homepage tile without removing its section or changing other tiles.",
		{ section: 0, index: 0, },
	),
	"set-manifest-version": {
		handler: async (c, a, f,) => {
			requireNoArgs(a, SET_MANIFEST_VERSION_USAGE,);
			const version = f["manifest-version"] as string | undefined;
			const versionNotes = f["version-notes"] as string | undefined;
			if (version === undefined && versionNotes === undefined) {
				throw new UsageError(
					"At least one of --manifest-version or --version-notes is required.",
					"usage_error",
					`Usage: ${SET_MANIFEST_VERSION_USAGE}`,
				);
			}
			// Shape validation runs before any client access: a batch dry-run
			// executes handlers against a throwing proxy client, so invalid
			// versions and hashes must fail here to keep the dry-run truthful.
			if (
				version !== undefined
				&& (typeof version !== "string" || version.trim() === "")
			) {
				throw new ClientValidationError(
					"App manifest version must be a non-empty string.",
					"validation_failed",
					"Pass the version string DSS should display in the Application header, for example 1.2.0.",
					{ projectKey: f["project-key"] ?? null, },
				);
			}
			if (versionNotes !== undefined && typeof versionNotes !== "string") {
				throw new ClientValidationError(
					"App manifest version notes must be a string.",
					"validation_failed",
					"Pass release notes as text, or an empty string to clear them.",
					{ projectKey: f["project-key"] ?? null, },
				);
			}
			const expectHash = f["expect-hash"] as string | undefined;
			if (
				expectHash !== undefined
				&& (typeof expectHash !== "string" || !/^[0-9a-fA-F]{64}$/.test(expectHash,))
			) {
				throw new ClientValidationError(
					"Expected manifest hash must be a 64-character SHA-256 hex digest.",
					"validation_failed",
					"Use the manifestHash value returned by the manifest-version read.",
					{ projectKey: f["project-key"] ?? null, },
				);
			}
			const result = await c.applications.setManifestVersion({
				...(version !== undefined ? { version, } : {}),
				...(versionNotes !== undefined ? { versionNotes, } : {}),
				...(f["expect-hash"] !== undefined ? { expectHash: f["expect-hash"] as string, } : {}),
				dryRun: executionMode(f,).dryRun,
			}, f["project-key"] as string | undefined,);
			if (result.outcome === "indeterminate") {
				// The PUT may or may not have landed. Fail nonzero without
				// claiming publication: the structured result travels in the
				// error details, and direct/batch runs surface exit code 2.
				throw new CommandResultFailure(
					{
						...result,
						publicationTransport: "public-app-manifest",
						uiPublicationVerified: false,
					},
					2,
					"ambiguous_outcome",
				);
			}
			return {
				...result,
				publicationTransport: "public-app-manifest",
				uiPublicationVerified: false,
			};
		},
		description:
			"Set the raw app-manifest version and/or version notes of a Dataiku App template through the public app-manifest endpoint. This is not a publish transaction: the persisted string becomes the template version that new instances inherit, and the visual UI remains an external gate.",
		examples: [
			"dss app set-manifest-version --manifest-version 2.0.0 --project-key MYAPP_TEMPLATE",
			'dss app set-manifest-version --version-notes "Release 2" --expect-hash 480039fce035bfcd98740cb4fd9e67763b8ba68cac43d16a6e25bd9abb7548e8 --dry-run',
		],
	},
	"validate-manifest": {
		handler: async (c, a, f,) => {
			requireNoArgs(
				a,
				commandUsage("app", "validate-manifest",),
			);
			const payload = jsonInput(f,);
			const manifest = payload ?? await c.applications.getInstanceManifest(
				f["project-key"] as string | undefined,
			);
			const result = await c.applications.validateAppManifest(
				manifest,
				f["project-key"] as string | undefined,
			);
			if (!result.valid) {
				throw new UsageError(
					"App manifest validation failed.",
					"validation_failed",
					undefined,
					{ result, },
				);
			}
			return result;
		},
		description:
			"Validate an app manifest against source-verifiable reference data (scenario IDs, managed-folder IDs, variable names). Without a payload, reads the target project's app manifest.",
		examples: [
			"dss app validate-manifest --data-file manifest.json --project-key MYAPP_TEMPLATE",
			"dss app validate-manifest --project-key MYAPP_TEMPLATE",
		],
	},
	"compare-manifest": {
		handler: (c, a, f,) => {
			requireArgs(a, 1, commandUsage("app", "compare-manifest",),);
			const projectKey = requiredStringFlag(
				f,
				"project-key",
				commandUsage("app", "compare-manifest",),
			);
			return c.applications.compareAppManifest(a[0], projectKey,);
		},
		description:
			"Compare a Dataiku App template with the target app instance (normalized hashes and deterministic path-level differences; only project identity fields are omitted).",
		examples: ["dss app compare-manifest my-app --project-key MYINSTANCE",],
	},
	"delete-instance": {
		handler: async (c, a, f,) => {
			requireNoArgs(a, DELETE_INSTANCE_USAGE,);
			const projectKey = requiredStringFlag(f, "project-key", DELETE_INSTANCE_USAGE,);
			const futureId = f["future-id"] === undefined
				? undefined
				: requiredStringFlag(f, "future-id", DELETE_INSTANCE_USAGE,);
			const expectedProjectIncarnation = f["expect-project-incarnation"] === undefined
				? undefined
				: requiredStringFlag(f, "expect-project-incarnation", DELETE_INSTANCE_USAGE,);
			if (
				expectedProjectIncarnation !== undefined
				&& !/^[0-9a-f]{64}$/.test(expectedProjectIncarnation,)
			) {
				throw new UsageError(
					"--expect-project-incarnation must be a 64-character lowercase SHA-256 hash.",
					"validation_failed",
				);
			}
			const unconfirmedCreation = parseBooleanOption(
				f["unconfirmed-creation"],
				"--unconfirmed-creation",
			) ?? false;
			if (unconfirmedCreation) {
				return {
					success: false,
					state: "UNCONFIRMED_CREATION",
					elapsedMs: 0,
					pollCount: 0,
					projectKey,
					...(futureId !== undefined ? { futureId, } : {}),
					deletePerformed: false,
					cleanupResolved: false,
					error:
						"Deletion cannot be automated because DSS returned no creation future ID and creation may still be running.",
					remediation: DELETE_INSTANCE_UNCONFIRMED_REMEDIATION,
				};
			}
			if (futureId === undefined) {
				try {
					await c.applications.deleteInstance(
						projectKey,
						expectedProjectIncarnation === undefined
							? undefined
							: { expectedProjectIncarnationHash: expectedProjectIncarnation, },
					);
					return { deleted: true, projectKey, };
				} catch (error) {
					if (error instanceof DataikuError && error.status === 404) {
						return { deleted: false, alreadyAbsent: true, projectKey, };
					}
					const classification = deleteFailureClassification(error,);
					return {
						success: false,
						state: "DELETE_FAILED",
						elapsedMs: 0,
						pollCount: 0,
						projectKey,
						deletePerformed: classification.deletePerformed,
						remediation: classification.remediation,
						...safeErrorSummary(error,),
					};
				}
			}

			// Reject an existing ordinary/template target before the supplied
			// future is touched. A missing target is allowed: its real creation
			// future may not have materialized the project yet.
			try {
				const manifest = await c.applications.getInstanceManifest(projectKey,);
				const details = typeof manifest.projectAppType === "string"
					? undefined
					: await c.projects.get(projectKey,);
				const projectAppType = typeof manifest.projectAppType === "string"
					? manifest.projectAppType
					: (details as Record<string, unknown> | undefined)?.projectAppType;
				if (projectAppType !== "APP_INSTANCE") {
					throw new ClientValidationError(
						"Only classic Dataiku App instance projects can be deleted through app delete-instance.",
						"validation_failed",
						"Use `dss app delete-instance` only for APP_INSTANCE projects; use `dss project delete` for templates or ordinary projects.",
						{ projectAppType: projectAppType ?? null, projectKey, },
					);
				}
			} catch (error) {
				if (error instanceof DataikuError && error.status === 404) {
					// The project may not exist yet while its verified creation
					// future is still live; let the future decide terminality.
				} else if (error instanceof DataikuError && error.status === 400) {
					throw new ClientValidationError(
						"Only classic Dataiku App instance projects can be deleted through app delete-instance.",
						"validation_failed",
						"Use `dss app delete-instance` only for APP_INSTANCE projects; use `dss project delete` for templates or ordinary projects.",
						{ projectAppType: null, projectKey, },
					);
				} else {
					throw error;
				}
			}

			// Waiting is read-only. The CLI never aborts a caller-supplied future:
			// a mismatched ID must not be able to cancel unrelated DSS work.
			let waited: FutureWaitResult;
			try {
				waited = await c.futures.wait(futureId, {
					pollIntervalMs: num(f["poll-interval"], "--poll-interval",),
					timeoutMs: num(f["timeout"], "--timeout",),
				},);
			} catch (error) {
				const absent = error instanceof DataikuError && error.status === 404;
				return {
					success: false,
					state: absent ? "FUTURE_UNVERIFIABLE" : "FUTURE_WAIT_FAILED",
					elapsedMs: 0,
					pollCount: 0,
					futureId,
					projectKey,
					deletePerformed: false,
					remediation: DELETE_INSTANCE_FUTURE_REMEDIATION,
					...(absent
						? {
							error:
								"The supplied creation future no longer exists, so its target identity cannot be verified.",
						}
						: safeErrorSummary(error,)),
				};
			}
			if (waited.timedOut === true) {
				return {
					...waited,
					success: false,
					state: "FUTURE_STILL_RUNNING",
					projectKey,
					deletePerformed: false,
					terminal: false,
					error:
						"The instance-creation future is still running, so the instance project was not deleted.",
					remediation: DELETE_INSTANCE_FUTURE_REMEDIATION,
				};
			}
			const futureTarget = futureTargetIdentity(waited.result,);
			if (futureTarget === null || futureTarget.projectKey !== projectKey) {
				return {
					...waited,
					success: false,
					state: futureTarget === null
						? "FUTURE_TARGET_UNVERIFIED"
						: "VERIFICATION_FAILED",
					projectKey,
					deletePerformed: false,
					error: futureTarget === null
						? "The terminal future did not report a target project, so it cannot authorize deletion."
						: "The terminal future names a different target project.",
					expected: { projectKey, },
					actual: futureTarget === null
						? { projectKey: null, }
						: { projectKey: futureTarget.projectKey, field: futureTarget.field, },
					remediation: DELETE_INSTANCE_FUTURE_REMEDIATION,
				};
			}
			if (expectedProjectIncarnation === undefined) {
				throw new UsageError(
					"--future-id requires --expect-project-incarnation so a completed future cannot authorize deletion of a replacement project that reused the same key.",
					"validation_failed",
				);
			}
			let deleted: boolean;
			try {
				await c.applications.deleteInstance(projectKey, {
					expectedProjectIncarnationHash: expectedProjectIncarnation,
				},);
				deleted = true;
			} catch (error) {
				if (error instanceof DataikuError && error.status === 404) {
					deleted = false;
				} else {
					const classification = deleteFailureClassification(error,);
					return {
						success: false,
						state: "DELETE_FAILED",
						elapsedMs: waited.elapsedMs,
						pollCount: waited.pollCount,
						futureId,
						projectKey,
						deletePerformed: classification.deletePerformed,
						remediation: classification.remediation,
						...safeErrorSummary(error,),
					};
				}
			}
			return {
				deleted,
				...(deleted ? {} : { alreadyAbsent: true, }),
				success: true,
				projectKey,
				futureId,
				futureState: waited.state,
				elapsedMs: waited.elapsedMs,
				pollCount: waited.pollCount,
			};
		},
		description:
			"Delete an app-instance project (destructive: removes the instance project). With --future-id, requires the recorded project-incarnation hash, waits without aborting, verifies that the terminal future reports this target, rechecks the incarnation, then deletes.",
		examples: [
			"dss app delete-instance --project-key MYINSTANCE",
			"dss app delete-instance --project-key MYINSTANCE --future-id dss-future-42 --expect-project-incarnation 0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef --timeout 30000 --poll-interval 2000",
		],
	},
	"business-app-instance-permissions": {
		handler: (c, a,) => {
			requireArgs(
				a,
				3,
				commandUsage("app", "business-app-instance-permissions",),
			);
			return c.applications.getBusinessAppInstanceUserPermissions(a[0], a[1], a[2],);
		},
		description: "Get a user's effective permissions on a Business App instance.",
		examples: ["dss app business-app-instance-permissions my-bapp INSTANCEPROJ alice",],
	},
	"permissions-snapshot": {
		handler: async (c, _a, f,) => {
			const usage = commandUsage("app", "permissions-snapshot",);
			requireNoArgs(_a, usage,);
			const output = requiredStringFlag(f, "output", usage,);
			const snapshotKey = await readAppPermissionsSnapshotKey(
				requiredStringFlag(f, "snapshot-key-file", usage,),
			);
			const projectKey = c.resolveProjectKey(f["project-key"] as string | undefined,);
			const projectIncarnation = await requireProjectIncarnationHash(c, projectKey,);
			const permissions = await c.projects.getPermissions(projectKey,);
			await assertProjectIncarnationHash(c, projectKey, projectIncarnation,);
			const snapshot = buildAppPermissionsSnapshot(
				projectKey,
				c.getBaseUrl(),
				projectIncarnation,
				permissions,
				snapshotKey,
			);
			writeAppPermissionsSnapshot(output, snapshot,);
			return {
				output,
				projectKey,
				dssUrl: snapshot.dssUrl,
				hash: snapshot.hash,
				projectIncarnationHash: snapshot.projectIncarnationHash,
				permissionsHash: snapshot.permissionsHash,
				capturedAt: snapshot.capturedAt,
			};
		},
		description:
			"Snapshot a project's access-control permissions to a local owner-only JSON file authenticated by a separate secret key; commit it only when repository policy permits.",
		examples: [
			"dss app permissions-snapshot --output app-permissions.json --snapshot-key-file app-permissions.key --project-key MYINSTANCE",
		],
	},
	"permissions-diff": {
		handler: async (c, _a, f,) => {
			const usage = commandUsage("app", "permissions-diff",);
			requireNoArgs(_a, usage,);
			const file = requiredStringFlag(f, "file", usage,);
			const snapshotKey = await readAppPermissionsSnapshotKey(
				requiredStringFlag(f, "snapshot-key-file", usage,),
			);
			const snapshot = await readAppPermissionsSnapshot(file, snapshotKey,);
			const projectKey = c.resolveProjectKey(f["project-key"] as string | undefined,);
			assertAppPermissionsSnapshotBinding(snapshot, projectKey, c.getBaseUrl(),);
			const currentProjectIncarnationHash = await requireProjectIncarnationHash(c, projectKey,);
			assertAppPermissionsSnapshotBinding(
				snapshot,
				projectKey,
				c.getBaseUrl(),
				currentProjectIncarnationHash,
			);
			const current = await c.projects.getPermissions(projectKey,);
			await assertProjectIncarnationHash(c, projectKey, snapshot.projectIncarnationHash,);
			const currentHash = appPermissionsHash(current,);
			const diff = diffAppPermissions(snapshot.permissions, current,);
			return {
				projectKey,
				backupHash: snapshot.permissionsHash,
				currentHash,
				changed: diff.changed,
				differences: diff.differences,
			};
		},
		description:
			"Authenticate a permission snapshot with its separate secret key and compare it against live project permissions, returning deterministic path-level differences.",
		examples: [
			"dss app permissions-diff --file app-permissions.json --snapshot-key-file app-permissions.key --project-key MYINSTANCE",
		],
	},
	"permissions-restore": {
		handler: async (c, _a, f,) => {
			const usage = commandUsage("app", "permissions-restore",);
			requireNoArgs(_a, usage,);
			const file = requiredStringFlag(f, "file", usage,);
			const snapshotKey = await readAppPermissionsSnapshotKey(
				requiredStringFlag(f, "snapshot-key-file", usage,),
			);
			const snapshot = await readAppPermissionsSnapshot(file, snapshotKey,);
			const projectKey = c.resolveProjectKey(f["project-key"] as string | undefined,);
			assertAppPermissionsSnapshotBinding(snapshot, projectKey, c.getBaseUrl(),);
			const currentProjectIncarnationHash = await requireProjectIncarnationHash(c, projectKey,);
			assertAppPermissionsSnapshotBinding(
				snapshot,
				projectKey,
				c.getBaseUrl(),
				currentProjectIncarnationHash,
			);
			const dryRun = executionMode(f,).dryRun;
			const before = await c.projects.getPermissions(projectKey,);
			await assertProjectIncarnationHash(c, projectKey, snapshot.projectIncarnationHash,);
			const beforeHash = appPermissionsHash(before,);
			const desiredHash = snapshot.permissionsHash;
			if (beforeHash === desiredHash) {
				return {
					projectKey,
					beforeHash,
					desiredHash,
					verifiedHash: beforeHash,
					applied: false,
					reason: "unchanged",
				};
			}
			if (dryRun) {
				return {
					dryRun: true,
					projectKey,
					beforeHash,
					desiredHash,
					verifiedHash: null,
					applied: false,
					differences: diffAppPermissions(snapshot.permissions, before,).differences,
				};
			}
			await c.projects.setPermissions(projectKey, snapshot.permissions,);
			const after = await c.projects.getPermissions(projectKey,);
			await assertProjectIncarnationHash(c, projectKey, snapshot.projectIncarnationHash,);
			const verifiedHash = appPermissionsHash(after,);
			if (verifiedHash !== desiredHash) {
				throw appPermissionsVerificationError(projectKey, { beforeHash, desiredHash, verifiedHash, },);
			}
			return {
				projectKey,
				beforeHash,
				desiredHash,
				verifiedHash,
				applied: true,
			};
		},
		description:
			"Restore a project's permissions from a snapshot file: authenticates every effective field with a separate secret key, refuses cross-project restores, reads before writing, only PUTs when changed, and refetches to verify the result.",
		examples: [
			"dss app permissions-restore --file app-permissions.json --snapshot-key-file app-permissions.key --project-key MYINSTANCE --dry-run",
		],
	},
},);
