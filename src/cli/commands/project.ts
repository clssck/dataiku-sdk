import { ClientValidationError, DataikuError, } from "../../errors.js";
import { deepMerge, } from "../../utils/deep-merge.js";
import type { FlowRenderFormat, } from "../../utils/flow-analysis.js";
import type { ProjectArchiveInspection, } from "../../utils/project-archive.js";
import { inspectProjectArchive, } from "../../utils/project-archive.js";
import { projectIncarnationHash, } from "../../utils/project-incarnation.js";
import { jsonInput, num, requiredJsonInput, requiredStringFlag, } from "../coerce.js";
import { executionMode, } from "../flags.js";
import { diagnoseProject, } from "../helpers/project-diagnosis.js";
import { CommandResultFailure, enqueueCliWarning, } from "../output.js";
import { compactProjectMapOutput, } from "../project-map-output.js";
import { resolveCredentials, } from "../runtime.js";
import { commandUsage, withUsage, } from "../syntax.js";
import type { CommandMeta, } from "../types.js";
import { requireArgs, requireNoArgs, UsageError, } from "../usage.js";

const INSPECT_ARCHIVE_USAGE = commandUsage("project", "inspect-archive",);
/** Maximum credential inventory entries echoed in the export warning. */
const EXPORT_CREDENTIAL_INVENTORY_LIMIT = 100;

function flowRenderFormat(value: string | boolean | undefined,): FlowRenderFormat | undefined {
	if (value === undefined) return undefined;
	if (value === "ascii" || value === "mermaid") return value;
	throw new UsageError("--render must be ascii or mermaid.", "invalid_enum",);
}

/** Local, DSS-free archive inspection shared by the local handler and the command handler. */
function inspectArchiveCommand(args: string[],): Promise<ProjectArchiveInspection> {
	requireArgs(args, 1, INSPECT_ARCHIVE_USAGE,);
	return inspectProjectArchive(args[0],);
}

export const projectCommands: Record<string, CommandMeta> = withUsage("project", {
	list: {
		handler: (c,) => c.projects.list(),
		description: "List all accessible projects.",
		examples: ["dss project list",],
	},
	get: {
		handler: (c, _a, f,) => c.projects.get(f["project-key"] as string | undefined,),
		description:
			"Get project settings and metadata (compact by default: empty values, metrics/version/image metadata dropped, permission flags collapsed to deniedPermissions; --full returns the raw DSS object).",
		examples: ["dss project get", "dss project get --project-key MYPROJ",],
	},
	doctor: {
		handler: (c, a, f,) => {
			requireNoArgs(a, commandUsage("project", "doctor",),);
			return c.projects.doctor(f["project-key"] as string | undefined,);
		},
		description:
			"Read-only project health report: recipe dependencies, missing datasets, failed scenarios, app references, saved model version lag, and visual recipe output schemas. Unverified checks are distinguished from confirmed issues.",
		examples: ["dss project doctor", "dss project doctor --project-key MYPROJ",],
	},
	diagnose: {
		handler: async (c, a, f,) => {
			requireNoArgs(a, commandUsage("project", "diagnose",),);
			const { apiKey, } = resolveCredentials(f,);
			return diagnoseProject(c, f["project-key"] as string | undefined, [apiKey,],);
		},
		description:
			"Review project health with bounded evidence from failed scenario runs, recipe code and input schemas, managed dataset connections and the project's DSS environment. Read-only; unknown or denied facts are identified.",
		examples: ["dss project diagnose", "dss project diagnose --project-key MYPROJ",],
	},
	metadata: {
		handler: (c, _a, f,) => c.projects.metadata(f["project-key"] as string | undefined,),
		description: "Get project-level metadata (tags, labels, custom fields).",
		examples: ["dss project metadata", "dss project metadata --project-key MYPROJ",],
	},
	flow: {
		handler: (c, _a, f,) => c.projects.flow(f["project-key"] as string | undefined,),
		description: "Get the raw flow graph (all datasets, recipes, and edges).",
		examples: ["dss project flow", "dss project flow --project-key MYPROJ",],
	},
	map: {
		handler: async (c, _a, f,) =>
			compactProjectMapOutput(
				await c.projects.map({
					projectKey: f["project-key"] as string | undefined,
					maxNodes: num(f["max-nodes"], "--max-nodes",),
					maxEdges: num(f["max-edges"], "--max-edges",),
					includeRaw: f["include-raw"] === true,
					render: flowRenderFormat(f["render"],),
				},),
			),
		validate: (_a, f,) => {
			flowRenderFormat(f["render"],);
			num(f["max-nodes"], "--max-nodes",);
			num(f["max-edges"], "--max-edges",);
		},
		description: "Get an analyzed flow map with zones, layers, components, and diagnostics.",
		examples: [
			"dss project map",
			"dss project map --max-nodes 50 --max-edges 100",
			"dss project map --render mermaid",
			"dss project map --include-raw",
		],
	},
	create: {
		handler: (c, a, f,) => {
			const usage = commandUsage("project", "create",);
			requireArgs(a, 2, usage,);
			const owner = f["owner"] as string | undefined;
			if (!owner) throw new UsageError(`--owner is required. Usage: ${usage}`,);
			return c.projects.createProject(a[0], a[1], owner, jsonInput(f,),);
		},
		description: "Create a new project with owner login and optional settings.",
		examples: ["dss project create MY_PROJ MyProject --owner alice",],
	},
	delete: {
		handler: async (c, a, f,) => {
			const usage = commandUsage("project", "delete",);
			requireArgs(a, 1, usage,);
			const projectKey = a[0];
			const expectedIncarnation = f["expect-project-incarnation"] === undefined
				? undefined
				: requiredStringFlag(f, "expect-project-incarnation", usage,);
			if (
				expectedIncarnation !== undefined
				&& !/^[0-9a-f]{64}$/.test(expectedIncarnation,)
			) {
				throw new UsageError(
					"--expect-project-incarnation must be a 64-character lowercase SHA-256 hash.",
					"validation_failed",
				);
			}
			const guarded = f["if-exists"] === true
				|| executionMode(f,).dryRun
				|| expectedIncarnation !== undefined;
			if (!guarded) {
				// Purely user-requested delete without any guard flag: keep the
				// historical direct DELETE, with no preflight probe.
				await c.projects.deleteProject(projectKey, f["drop-data"] === true,);
				return { deleted: projectKey, };
			}

			// Guarded path: existence and identity must be verified before any
			// DELETE. A missing creationTag or an incarnation mismatch refuses
			// before the DELETE under possible project-key reuse.
			let currentIncarnation: string | undefined;
			try {
				const details = await c.projects.get(projectKey,);
				if (expectedIncarnation !== undefined) {
					currentIncarnation = projectIncarnationHash(projectKey, details,);
					if (currentIncarnation === undefined) {
						throw new ClientValidationError(
							`DSS did not return creationTag identity for project ${projectKey}. Refusing to delete without project-incarnation verification.`,
							"validation_failed",
							"Project-key reuse cannot be excluded. Refusing the DELETE; re-read the project and retry with a hash captured from that incarnation.",
							{ projectKey, },
						);
					}
					if (currentIncarnation !== expectedIncarnation) {
						throw new ClientValidationError(
							`Project ${projectKey} is not the same project incarnation recorded for this operation. Refusing to delete after project-key reuse.`,
							"validation_failed",
							"Re-read the current project and retry only with an artifact captured from that incarnation.",
							{
								projectKey,
								expectedProjectIncarnationHash: expectedIncarnation,
								currentProjectIncarnationHash: currentIncarnation,
							},
						);
					}
				}
			} catch (error) {
				if (error instanceof DataikuError && error.status === 404) {
					// Already absent: converge only when the caller asked for it.
					if (f["if-exists"] !== true) throw error;
					return { deleted: false, alreadyAbsent: true, projectKey, };
				}
				throw error;
			}
			if (executionMode(f,).dryRun) {
				return {
					deleted: false,
					dryRun: true,
					projectKey,
					...(currentIncarnation !== undefined
						? { projectIncarnationHash: currentIncarnation, }
						: {}),
				};
			}
			await c.projects.deleteProject(projectKey, f["drop-data"] === true,);
			return {
				deleted: true,
				projectKey,
				...(currentIncarnation !== undefined
					? { projectIncarnationHash: currentIncarnation, }
					: {}),
			};
		},
		description:
			"Delete a project (destructive). --drop-data also clears managed datasets; --if-exists treats an absent project as already deleted; --dry-run verifies without deleting; --expect-project-incarnation HASH refuses deletion unless the project still matches the recorded incarnation.",
		examples: ["dss project delete MY_PROJ",],
	},
	duplicate: {
		handler: (c, a, f,) => {
			requireArgs(
				a,
				3,
				commandUsage("project", "duplicate",),
			);
			return c.projects.duplicate(a[0], a[1], a[2], jsonInput(f,),);
		},
		description: "Duplicate a project into a new project key.",
		examples: ["dss project duplicate SRC NEW NewProject",],
	},
	export: {
		handler: async (c, a, f,) => {
			requireArgs(
				a,
				1,
				commandUsage("project", "export",),
			);
			const out = f["output"] as string | undefined;
			if (!out) throw new UsageError("--output PATH is required.", "missing_required_flag",);
			const rawMethod = f["method"];
			const methodText = typeof rawMethod === "string" ? rawMethod.trim().toUpperCase() : undefined;
			const method = methodText === "GET" ? "GET" : methodText === "POST" ? "POST" : undefined;
			if (rawMethod !== undefined && method === undefined) {
				throw new UsageError(
					`--method must be GET or POST (got ${JSON.stringify(rawMethod,)}).`,
					"invalid_enum",
				);
			}
			await c.projects.exportArchive(
				a[0],
				out,
				jsonInput(f,),
				method === undefined ? {} : { method, },
			);
			const inspection = await inspectProjectArchive(out,);
			const findings = inspection.credentialFindings;
			if (findings.length > 0) {
				enqueueCliWarning({
					code: "export_contains_credentials",
					message:
						`The exported archive '${out}' contains ${findings.length} credential-bearing structure(s) `
						+ "(member paths and key names only; values are never printed). "
						+ "DSS exports credentials, API keys and secret-named variables verbatim.",
					hint:
						"Sanitize the archive before sharing or uploading it. Overwriting an object in versioned storage does not erase its retained versions: "
						+ "once an unsanitized archive is uploaded, rotate the exposed credentials.",
					total: findings.length,
					shown: Math.min(findings.length, EXPORT_CREDENTIAL_INVENTORY_LIMIT,),
					findings: findings.slice(0, EXPORT_CREDENTIAL_INVENTORY_LIMIT,),
				},);
			}
			return { path: out, credentialFindings: findings.length, };
		},
		description:
			"Export a local ZIP. POST (default) supports all options; GET accepts exportUploads, exportManaged, exportAnalysisModels and exportSavedModels. The archive is not redacted: credentialFindings counts findings, and export_contains_credentials warns with member paths and key names only.",
		examples: [
			"dss project export MY_PROJ --output ./my_proj.zip",
			"dss project export MY_PROJ --output ./my_proj.zip --method GET --data '{\"exportUploads\":true}'",
		],
	},
	"test-report": {
		handler: async (c, _a, f,) => {
			const requested = f["format"] ?? "junit";
			const format = (["junit", "html",] as const).find((name,) => name === requested,);
			if (format === undefined) {
				throw new UsageError("--format must be junit or html.", "invalid_enum",);
			}
			const options = { bundleId: f["bundle-id"] as string | undefined, format, };
			const projectKey = f["project-key"] as string | undefined;
			const out = f["output"] as string | undefined;
			if (out) {
				const bytes = await c.projects.downloadTestScenarioRunsReport(out, projectKey, options,);
				return { path: out, bytes, format, };
			}
			if (format === "html") {
				throw new UsageError(
					"--output PATH is required for --format html (the page is not printed to stdout).",
					"missing_required_flag",
				);
			}
			return { format, report: await c.projects.getTestScenarioRunsReport(projectKey, options,), };
		},
		description:
			"Download the report of the latest test-scenario runs (scenarios marked as test): JUnit XML by default, an HTML page with --format html. Without --output the JUnit XML is returned in the `report` field; --output PATH writes the file instead (required for html). On an Automation node --bundle-id selects the bundle, otherwise the active bundle is reported.",
		examples: [
			"dss project test-report --project-key MYPROJ",
			"dss project test-report --format html --output ./test-report.html --project-key MYPROJ",
		],
	},
	"testing-status": {
		handler: (c, _a, f,) =>
			c.projects.getTestingStatus(
				f["project-key"] as string | undefined,
				f["bundle-id"] as string | undefined,
			),
		description:
			"Get the testing status of a project: the worst outcome across the last runs of its test scenarios. On an Automation node --bundle-id restricts it to runs made while that bundle was active.",
		examples: ["dss project testing-status --project-key MYPROJ",],
	},
	import: {
		handler: async (c, a, f,) => {
			const usage = commandUsage("project", "import",);
			requireArgs(a, 1, usage,);
			const settings = jsonInput(f,) ?? {};
			const rawTarget = f["target-project-key"] as string | undefined;
			const targetProjectKey = rawTarget?.trim();
			if (rawTarget !== undefined && targetProjectKey === "") {
				throw new UsageError(`--target-project-key must not be empty. Usage: ${usage}`,);
			}
			const settingsTarget = settings.targetProjectKey;
			if (
				settingsTarget !== undefined
				&& (typeof settingsTarget !== "string" || settingsTarget.trim() === "")
			) {
				throw new UsageError(
					`targetProjectKey in import settings must be a non-empty string. Usage: ${usage}`,
				);
			}
			if (
				targetProjectKey !== undefined
				&& settingsTarget !== undefined
				&& targetProjectKey !== settingsTarget.trim()
			) {
				throw new UsageError(
					`--target-project-key conflicts with targetProjectKey in import settings. Usage: ${usage}`,
				);
			}
			const result = await c.projects.importProjectFromArchive(
				a[0],
				targetProjectKey === undefined ? settings : { ...settings, targetProjectKey, },
			);
			if (result.success !== true) {
				throw new CommandResultFailure(
					{ ...result, resource: "project", action: "import", stage: "process", },
					2,
				);
			}
			return result;
		},
		description:
			"Upload and process a project archive, optionally overriding its project key. The archive is validated locally before upload; verified success reports the used project key, explicit request/actual remapping, and the landed incarnation hash.",
		examples: [
			"dss project import ./my_proj.zip",
			"dss project import ./my_proj.zip --target-project-key MY_PROJ",
		],
	},
	"inspect-archive": {
		handler: async (_c, a,) => inspectArchiveCommand(a,),
		localHandler: inspectArchiveCommand,
		description:
			"Read-only local inspection of a project export archive: member names, sizes, manifest validity, archive issues (including credential_structure and residue_scan_skipped warnings), a credentialFindings inventory of credential-bearing member paths and key names (values are never reported), and the source project key. Never contacts DSS.",
		examples: ["dss project inspect-archive ./my_proj.zip",],
	},
	"permissions-set": {
		handler: async (c, _a, f,) => {
			const body = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (permissions object).",
			);
			await c.projects.setPermissions(f["project-key"] as string | undefined, body,);
			return { updated: true, };
		},
		description: "Replace a project's permissions.",
		examples: ["dss project permissions-set --data-file perms.json --project-key MY_PROJ",],
	},
	"permissions-get": {
		handler: (c, _a, f,) => c.projects.getPermissions(f["project-key"] as string | undefined,),
		description: "Get a project's permissions.",
		examples: ["dss project permissions-get --project-key MY_PROJ",],
	},
	"metadata-set": {
		handler: async (c, _a, f,) => {
			const metadata = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (full metadata object).",
			);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "metadata-set",
					resource: "project",
					next: metadata,
				};
			}
			await c.projects.setMetadata(f["project-key"] as string | undefined, metadata,);
			return { updated: true, };
		},
		description:
			"Replace project metadata with a full object obtained from a previous metadata GET. Fields absent from the payload are removed.",
		examples: [
			"dss project metadata-set --data-file metadata.json --project-key MY_PROJ --dry-run",
		],
	},
	"tags-get": {
		handler: (c, _a, f,) => c.projects.tags(f["project-key"] as string | undefined,),
		description: "Get project-level tags as a dictionary of tag name to display settings.",
		examples: ["dss project tags-get", "dss project tags-get --project-key MY_PROJ",],
	},
	"tags-set": {
		handler: async (c, _a, f,) => {
			const tags = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (full tags object).",
			);
			if (executionMode(f,).dryRun) {
				return {
					dryRun: true,
					action: "tags-set",
					resource: "project",
					next: tags,
				};
			}
			await c.projects.setTags(
				f["project-key"] as string | undefined,
				tags as Parameters<typeof c.projects.setTags>[1],
			);
			return { updated: true, };
		},
		description:
			"Replace project tags with a full object obtained from a previous tags GET. Tags absent from the payload are removed.",
		examples: [
			'dss project tags-set --data \'{"tags":{"production":{"color":"#28aadd"}}}\' --project-key MY_PROJ --dry-run',
		],
	},
	"settings-get": {
		handler: (c, _a, f,) => c.projects.getSettings(f["project-key"] as string | undefined,),
		description: "Get a project's settings.",
		examples: ["dss project settings-get --project-key MY_PROJ",],
	},
	"settings-set": {
		handler: async (c, _a, f,) => {
			const body = requiredJsonInput(
				f,
				"--data, --data-file, or --stdin is required (settings object).",
			);
			const projectKey = f["project-key"] as string | undefined;
			const current = await c.projects.getSettings(projectKey,);
			const next = deepMerge(current, body,);
			await c.projects.setSettings(projectKey, next,);
			return { updated: true, };
		},
		description: "Update a project's settings via JSON merge.",
		examples: ["dss project settings-set --data-file settings.json --project-key MY_PROJ",],
	},
	"push-to-git-remote": {
		handler: async (c, a, f,) => {
			await c.projects.pushToGitRemote(a[0], f["project-key"] as string | undefined,);
			return { pushed: a[0], resource: "project", };
		},
		description:
			"Push the project to a Git remote already declared in DSS (per-project Git mode). Branches, commits, pulls, and remotes: dss project-git.",
		examples: ["dss project push-to-git-remote origin --plan",],
	},
},);
