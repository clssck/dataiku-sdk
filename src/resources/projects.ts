import type { DataikuGetOptions, } from "../client.js";
import { ClientValidationError, DataikuError, unexpectedResponseError, } from "../errors.js";
import { isRequestDeadlineError, } from "../utils/polling.js";
import { writeResponseToFile, } from "../utils/response-file.js";

import type {
	FlowMapOptions,
	ProjectDetails,
	ProjectMetadata,
	ProjectSummary,
	ProjectTags,
} from "../schemas.js";
import {
	ProjectDetailsSchema,
	ProjectMetadataSchema,
	ProjectSummaryArraySchema,
	ProjectTagsSchema,
} from "../schemas.js";
import type { AnalyzedFlowMap, FlowMapRendering, } from "../utils/flow-analysis.js";
import { analyzeFlowMap, flowTopologyFingerprint, renderFlowMap, } from "../utils/flow-analysis.js";
import type {
	NormalizedFlowEdge,
	NormalizedFlowMap,
	NormalizedFlowNode,
} from "../utils/flow-map.js";
import { normalizeFlowGraph, } from "../utils/flow-map.js";
import { assertImportableProjectArchive, } from "../utils/project-archive.js";
import { projectIncarnationHash, } from "../utils/project-incarnation.js";
import { BaseResource, requirePathSegment, } from "./base.js";
import { type ProjectDoctorResult, runProjectDoctor, } from "./project-doctor.js";

// ---------------------------------------------------------------------------
// Timeout helper for optional metadata fetches
// ---------------------------------------------------------------------------

interface OptionalMetadataResult<T,> {
	value?: T;
	warning?: string;
}

/**
 * Runs an optional metadata fetch under a total budget. The fetcher receives
 * the client GET options and must pass `timeoutMs` through to its request, so
 * the client owns the deadline: the in-flight request is aborted when the
 * budget expires and no further retry is started afterwards. Expiry of the
 * total budget resolves to a warning so the map still returns; an earlier
 * per-request failure is reported as "unavailable" (classified with the same
 * deadline check the wait loops use).
 */
async function fetchWithTimeout<T,>(
	label: string,
	timeoutMs: number,
	fetcher: (options: DataikuGetOptions,) => Promise<T>,
): Promise<OptionalMetadataResult<T>> {
	const deadlineAt = Date.now() + timeoutMs;
	try {
		return { value: await fetcher({ timeoutMs, },), };
	} catch (error: unknown) {
		if (isRequestDeadlineError(error, deadlineAt,)) {
			return {
				warning: `${label} metadata timed out after ${timeoutMs}ms; continuing without it.`,
			};
		}
		const detail = error instanceof Error ? error.message : String(error,);
		return {
			warning: `${label} metadata unavailable: ${detail}`,
		};
	}
}

// ---------------------------------------------------------------------------
// Flow map truncation
// ---------------------------------------------------------------------------

interface FlowMapTruncationSummary {
	truncated: boolean;
	maxNodes: number | null;
	maxEdges: number | null;
	nodeCountBefore: number;
	nodeCountAfter: number;
	edgeCountBefore: number;
	edgeCountAfter: number;
}

function computeRootsAndLeaves(
	nodes: NormalizedFlowNode[],
	edges: NormalizedFlowEdge[],
): { roots: string[]; leaves: string[]; } {
	const inDegree = new Map<string, number>();
	const outDegree = new Map<string, number>();

	for (const node of nodes) {
		inDegree.set(node.id, 0,);
		outDegree.set(node.id, 0,);
	}

	for (const edge of edges) {
		inDegree.set(edge.to, (inDegree.get(edge.to,) ?? 0) + 1,);
		outDegree.set(edge.from, (outDegree.get(edge.from,) ?? 0) + 1,);
	}

	const roots = nodes
		.filter((node,) => (inDegree.get(node.id,) ?? 0) === 0,)
		.map((node,) => node.id,)
		.sort((a, b,) => a.localeCompare(b,),);

	const leaves = nodes
		.filter((node,) => (outDegree.get(node.id,) ?? 0) === 0,)
		.map((node,) => node.id,)
		.sort((a, b,) => a.localeCompare(b,),);

	return { roots, leaves, };
}

function truncateFlowMap(
	normalized: NormalizedFlowMap,
	maxNodes: number | undefined,
	maxEdges: number | undefined,
): { map: NormalizedFlowMap; truncation: FlowMapTruncationSummary; } {
	const nodes = maxNodes === undefined ? normalized.nodes : normalized.nodes.slice(0, maxNodes,);
	const nodeIds = new Set(nodes.map((node,) => node.id,),);
	const edgesWithinNodes = normalized.edges.filter(
		(edge,) => nodeIds.has(edge.from,) && nodeIds.has(edge.to,),
	);
	const edges = maxEdges === undefined ? edgesWithinNodes : edgesWithinNodes.slice(0, maxEdges,);

	const { roots, leaves, } = computeRootsAndLeaves(nodes, edges,);
	const truncation: FlowMapTruncationSummary = {
		truncated: nodes.length < normalized.nodes.length || edges.length < normalized.edges.length,
		maxNodes: maxNodes ?? null,
		maxEdges: maxEdges ?? null,
		nodeCountBefore: normalized.nodes.length,
		nodeCountAfter: nodes.length,
		edgeCountBefore: normalized.edges.length,
		edgeCountAfter: edges.length,
	};

	const warnings = truncation.truncated
		? [
			...normalized.warnings,
			`Flow map truncated (nodes ${truncation.nodeCountAfter}/${truncation.nodeCountBefore}, edges ${truncation.edgeCountAfter}/${truncation.edgeCountBefore}).`,
		]
		: normalized.warnings;

	return {
		map: {
			...normalized,
			nodes,
			edges,
			roots,
			leaves,
			warnings,
			stats: {
				nodeCount: nodes.length,
				edgeCount: edges.length,
				datasets: nodes.filter((node,) => node.kind === "dataset",).length,
				recipes: nodes.filter((node,) => node.kind === "recipe",).length,
				roots: roots.length,
				leaves: leaves.length,
			},
		},
		truncation,
	};
}

// ---------------------------------------------------------------------------
// Public interfaces
// ---------------------------------------------------------------------------

export interface FlowMapResult {
	map: AnalyzedFlowMap;
	truncation: FlowMapTruncationSummary;
	rendering?: FlowMapRendering;
	raw?: unknown;
}

export type ProjectLifecycleSettings = Record<string, unknown>;

export type ProjectDuplicationMode = "MINIMAL" | "SHARING" | "FULL" | "NONE" | (string & {});

export interface ProjectDuplicateOptions {
	duplicationMode?: ProjectDuplicationMode;
	exportAnalysisModels?: boolean;
	exportSavedModels?: boolean;
	exportGitRepository?: boolean | null;
	exportInsightsData?: boolean;
	remapping?: Record<string, unknown>;
	targetProjectFolderId?: string;
}

const GET_EXPORT_OPTIONS = [
	"exportUploads",
	"exportManaged",
	"exportAnalysisModels",
	"exportSavedModels",
] as const;

/** Query string of the documented `GET …/export`; unsupported or non-boolean options are errors. */
export function projectExportQuery(options: ProjectExportOptions | undefined,): string {
	const query = new URLSearchParams();
	for (const [key, value,] of Object.entries(options ?? {},)) {
		if (value === undefined) continue;
		const name = key === "exportManagedFS" ? "exportManaged" : key;
		if (!(GET_EXPORT_OPTIONS as readonly string[]).includes(name,)) {
			throw new ClientValidationError(
				`Project export option ${JSON.stringify(key,)} is not available on GET /export; `
					+ `GET supports ${
						GET_EXPORT_OPTIONS.join(", ",)
					}. Use the default POST transport for other options.`,
			);
		}
		if (typeof value !== "boolean") {
			throw new ClientValidationError(`Project export option ${key} must be true or false.`,);
		}
		if (query.has(name,) && query.get(name,) !== String(value,)) {
			throw new ClientValidationError(
				`Project export options ${key} and ${name} conflict; pass only one.`,
			);
		}
		query.set(name, String(value,),);
	}
	const text = query.toString();
	return text === "" ? "" : `?${text}`;
}

export interface ProjectExportOptions {
	exportUploads?: boolean;
	exportManagedFS?: boolean;
	exportAnalysisModels?: boolean;
	exportSavedModels?: boolean;
	exportModelEvaluationStores?: boolean;
	exportManagedFolders?: boolean;
	exportAllInputDatasets?: boolean;
	exportAllDatasets?: boolean;
	exportAllInputManagedFolders?: boolean;
	exportGitRepository?: boolean;
	exportInsightsData?: boolean;
	exportPromptStudioHistories?: boolean;
	[key: string]: unknown;
}

export interface ProjectPermissionRule {
	group?: string;
	user?: string;
	admin?: boolean;
	readProjectContent?: boolean;
	writeProjectContent?: boolean;
	readDashboards?: boolean;
	writeDashboards?: boolean;
	runScenarios?: boolean;
	manageDashboardAuthorizations?: boolean;
	manageExposedElements?: boolean;
	moderateDashboards?: boolean;
	[key: string]: unknown;
}

export interface ProjectPermissions {
	owner?: string;
	permissions?: ProjectPermissionRule[];
	[key: string]: unknown;
}

export interface ProjectImportUploadResult {
	id: string;
	[key: string]: unknown;
}
export interface ProjectImportSettings {
	targetProjectKey?: string;
	remapping?: Record<string, unknown>;
	[key: string]: unknown;
}

export interface ProjectImportProcessResult {
	/** Present on definitive responses; a missing or non-boolean value makes the outcome indeterminate. */
	success?: boolean;
	/** Project key DSS actually created (after remapping). Definitive success includes it. */
	usedProjectKey?: string;
	[key: string]: unknown;
}

export interface ProjectImportResult extends ProjectImportProcessResult {
	importId: string;
	/** Key the import was bound to: the explicit settings target, else the archive manifest's key. Known on success. */
	requestedProjectKey?: string;
	/** True when usedProjectKey differs from requestedProjectKey (set only when both are known). */
	remapped?: boolean;
	/** SHA-256 fingerprint of the landed project's creationTag. Present on verified success. */
	projectIncarnationHash?: string;
}

// ---------------------------------------------------------------------------
// Resource
// ---------------------------------------------------------------------------

const DEFAULT_MAX_NODES = 300;
const DEFAULT_MAX_EDGES = 600;
const DEFAULT_METADATA_TIMEOUT_MS = 1_500;
const PROJECT_IMPORT_AMBIGUOUS_REMEDIATION =
	"Import processing left DSS state indeterminate. Inspect the archive with `dss project inspect-archive <file>` and the live projects with `dss project list` before retrying the import.";

export interface TestScenarioRunsReportOptions {
	/** Automation-node bundle whose test runs are reported; the active bundle when omitted. */
	bundleId?: string;
	/** `junit` (default) is JUnit XML; `html` is a rendered page. */
	format?: "junit" | "html";
}

function testReportRoute(options: TestScenarioRunsReportOptions,): string {
	return options.format === "html"
		? "last-test-scenario-runs-html-report"
		: "last-test-scenario-runs-report";
}

export class ProjectsResource extends BaseResource {
	/** Create a new project. */
	async createProject(
		projectKey: string,
		name: string,
		ownerLogin: string,
		settings?: ProjectLifecycleSettings | null,
	): Promise<Record<string, unknown>> {
		return this.client.post<Record<string, unknown>>("/public/api/projects/", {
			projectKey,
			name,
			owner: ownerLogin,
			settings: settings ?? null,
			description: null,
			permissions: [],
			tags: [],
		},);
	}

	/** Delete a project using the lifecycle endpoint. */
	async deleteProject(projectKey: string, dropData = false,): Promise<void> {
		const enc = encodeURIComponent(projectKey,);
		await this.client.del(
			`/public/api/projects/${enc}?clearManagedDatasets=${
				String(dropData,)
			}&clearOutputManagedFolders=false&clearJobAndScenarioLogs=true&wait=true`,
		);
	}

	/** Duplicate a project. */
	async duplicate(
		projectKey: string,
		targetProjectKey: string,
		targetProjectName: string,
		options?: ProjectDuplicateOptions,
	): Promise<Record<string, unknown>> {
		const body = {
			targetProjectName,
			targetProjectKey,
			duplicationMode: options?.duplicationMode ?? "MINIMAL",
			exportAnalysisModels: options?.exportAnalysisModels ?? true,
			exportSavedModels: options?.exportSavedModels ?? true,
			exportGitRepository: options?.exportGitRepository ?? null,
			exportInsightsData: options?.exportInsightsData ?? true,
			remapping: options?.remapping ?? {},
			...(options?.targetProjectFolderId !== undefined
				? { targetProjectFolderId: options.targetProjectFolderId, }
				: {}),
		};
		return this.client.post<Record<string, unknown>>(
			`/public/api/projects/${encodeURIComponent(projectKey,)}/duplicate/`,
			body,
		);
	}

	/**
	 * Export a project archive to a local file.
	 *
	 * Default (`method: "POST"`): `POST /projects/{projectKey}/export` with the
	 * options as a JSON body — the route the official Python client uses, and the
	 * only one that accepts every option below.
	 *
	 * `method: "GET"`: the route the REST reference documents,
	 * `GET /projects/{projectKey}/export?exportUploads&exportManaged&exportAnalysisModels&exportSavedModels`.
	 * Only those four booleans exist there (`exportManagedFS` is accepted as an
	 * alias of `exportManaged`); any other option is rejected rather than silently dropped.
	 */
	async exportArchive(
		projectKey: string,
		filePath: string,
		options?: ProjectExportOptions,
		transport: { method?: "POST" | "GET"; } = {},
	): Promise<void> {
		const method = transport.method ?? "POST";
		if (method !== "POST" && method !== "GET") {
			throw new ClientValidationError(
				`projects.exportArchive: method must be POST or GET (got ${JSON.stringify(method,)}).`,
			);
		}
		const endpoint = `/public/api/projects/${encodeURIComponent(projectKey,)}/export`;
		const res = method === "GET"
			? await this.client.stream(`${endpoint}${projectExportQuery(options,)}`,)
			: await this.client.postStream(endpoint, options ?? {},);
		if (!res.body) {
			throw unexpectedResponseError("projects.exportArchive response did not include a body",);
		}

		await writeResponseToFile(filePath, res,);
	}

	/** Upload a project archive and return its temporary import handle. */
	async prepareProjectImport(filePath: string,): Promise<ProjectImportUploadResult> {
		const upload = await this.client.uploadJson<ProjectImportUploadResult>(
			"/public/api/projects/import/upload",
			filePath,
			"tmp-import.zip",
		);
		if (!upload || typeof upload.id !== "string" || upload.id.trim() === "") {
			throw new ClientValidationError(
				"DSS accepted the project archive upload but did not return a temporary import id.",
				"ambiguous_outcome",
				"The archive may remain in temporary DSS storage, but no project import was started. Inspect DSS before retrying.",
			);
		}
		return upload;
	}

	/** Process an uploaded archive into a DSS project. */
	async processProjectImport(
		importId: string,
		settings: ProjectImportSettings = {},
	): Promise<ProjectImportProcessResult> {
		const body = Object.keys(settings,).length === 0 ? { _: "_", } : settings;
		try {
			const response = await this.client.post<ProjectImportProcessResult>(
				`/public/api/projects/import/${encodeURIComponent(importId,)}/process`,
				body,
			);
			// An empty or null 2xx body carries no definitive outcome: DSS may
			// have created the project, partially processed it, or done nothing.
			if (!response) {
				throw new ClientValidationError(
					"DSS accepted the import process request but returned no response body: the project may or may not have been created.",
					"ambiguous_outcome",
					PROJECT_IMPORT_AMBIGUOUS_REMEDIATION,
					{
						importId,
						...(typeof settings.targetProjectKey === "string"
								&& settings.targetProjectKey.trim() !== ""
							? { targetProjectKey: settings.targetProjectKey, }
							: {}),
					},
				);
			}
			return response;
		} catch (error) {
			// A transport timeout or server-side 5xx leaves the import outcome
			// unknowable: the project may or may not exist. Surface that as an
			// ambiguous outcome — never as a definitive failure. A 2xx
			// response that carried a non-JSON body has the same property.
			if (
				error instanceof DataikuError
				&& (
					error.status === 0
					|| error.status >= 500
					|| (error.status >= 200 && error.status < 300)
				)
			) {
				throw new ClientValidationError(
					error.status >= 200 && error.status < 300
						? "DSS returned a non-JSON process response: the import outcome is indeterminate and the project may or may not have been created."
						: "DSS returned no definitive import result: the project may or may not have been created.",
					"ambiguous_outcome",
					PROJECT_IMPORT_AMBIGUOUS_REMEDIATION,
					{
						importId,
						...(typeof settings.targetProjectKey === "string"
								&& settings.targetProjectKey.trim() !== ""
							? { targetProjectKey: settings.targetProjectKey, }
							: {}),
					},
					{ cause: error, },
				);
			}
			throw error;
		}
	}

	/**
	 * Upload and process a project archive.
	 *
	 * The archive is validated locally before anything is uploaded. Definitive
	 * failures surface the process response verbatim (with `importId`); every
	 * indeterminate path throws ClientValidationError(`ambiguous_outcome`).
	 * Verified success carries the actually-used project key, the requested
	 * key when known (with explicit `remapped` reporting), and the landed
	 * project's incarnation hash for identity-bound cleanup and guarded deletes.
	 */
	async importProjectFromArchive(
		filePath: string,
		settings: ProjectImportSettings = {},
	): Promise<ProjectImportResult> {
		// Fatal archive problems abort before any DSS call or upload.
		const inspection = await assertImportableProjectArchive(filePath,);
		const requestedProjectKey = typeof settings.targetProjectKey === "string"
				&& settings.targetProjectKey.trim() !== ""
			? settings.targetProjectKey
			: inspection.sourceProjectKey;

		const upload = await this.prepareProjectImport(filePath,);
		const result = await this.processProjectImport(upload.id, settings,);
		const importId = upload.id;

		if (typeof result.success !== "boolean") {
			throw new ClientValidationError(
				"DSS returned a process response without a boolean success field: the import outcome is indeterminate.",
				"ambiguous_outcome",
				PROJECT_IMPORT_AMBIGUOUS_REMEDIATION,
				{
					importId,
					...(requestedProjectKey !== undefined
						? { targetProjectKey: requestedProjectKey, }
						: {}),
				},
			);
		}
		if (result.success === false) {
			// Definitive DSS-side failure: keep the response authoritative and
			// let the command layer report it as a plain command failure.
			return { ...result, success: false, importId, };
		}

		const usedProjectKey = typeof result.usedProjectKey === "string"
				&& result.usedProjectKey.trim() !== ""
			? result.usedProjectKey
			: undefined;
		if (usedProjectKey === undefined) {
			throw new ClientValidationError(
				"DSS reported import success but did not name the project that was created.",
				"ambiguous_outcome",
				PROJECT_IMPORT_AMBIGUOUS_REMEDIATION,
				{
					importId,
					...(requestedProjectKey !== undefined
						? { targetProjectKey: requestedProjectKey, }
						: {}),
				},
			);
		}

		// Verify the claimed landing and capture identity for cleanup binding.
		let details: ProjectDetails;
		try {
			details = await this.get(usedProjectKey,);
		} catch (error) {
			if (
				error instanceof DataikuError
				&& (error.status === 404 || error.status === 0 || error.status >= 500)
			) {
				throw new ClientValidationError(
					`DSS reported import success for project ${usedProjectKey}, but the project could not be re-read for verification.`,
					"ambiguous_outcome",
					PROJECT_IMPORT_AMBIGUOUS_REMEDIATION,
					{ importId, usedProjectKey, },
					{ cause: error, },
				);
			}
			throw error;
		}
		const incarnation = projectIncarnationHash(usedProjectKey, details,);
		if (incarnation === undefined) {
			throw new ClientValidationError(
				`DSS imported project ${usedProjectKey}, but returned no creationTag identity.`,
				"ambiguous_outcome",
				"Refusing to claim identity-bound success without a project-incarnation hash. Verify the project identity before any cleanup or guarded delete.",
				{ importId, usedProjectKey, },
			);
		}

		return {
			...result,
			success: true,
			importId,
			usedProjectKey,
			projectIncarnationHash: incarnation,
			...(requestedProjectKey === undefined
				? {}
				: {
					requestedProjectKey,
					remapped: requestedProjectKey !== usedProjectKey,
				}),
		};
	}

	/** Get project permissions. */
	async getPermissions(projectKey?: string,): Promise<ProjectPermissions> {
		return this.client.get<ProjectPermissions>(
			`/public/api/projects/${this.enc(projectKey,)}/permissions`,
		);
	}

	/** Set project permissions. */
	async setPermissions(
		projectKey: string | undefined,
		permissions: ProjectPermissions,
	): Promise<void> {
		await this.client.putVoid(
			`/public/api/projects/${this.enc(projectKey,)}/permissions`,
			permissions,
		);
	}

	/** Get project settings. */
	async getSettings(projectKey?: string,): Promise<ProjectLifecycleSettings> {
		return this.client.get<ProjectLifecycleSettings>(
			`/public/api/projects/${this.enc(projectKey,)}/settings`,
		);
	}

	/** Set project settings. */
	async setSettings(projectKey: string | undefined, body: ProjectLifecycleSettings,): Promise<void> {
		await this.client.putVoid(
			`/public/api/projects/${this.enc(projectKey,)}/settings`,
			body,
		);
	}

	/** List all projects visible to the API key. */
	async list(): Promise<ProjectSummary[]> {
		const raw = await this.client.get("/public/api/projects/",);
		return this.client.safeParse(ProjectSummaryArraySchema, raw, "projects.list",);
	}

	/** Get details for a single project. */
	async get(projectKey?: string,): Promise<ProjectDetails> {
		const enc = this.enc(projectKey,);
		const raw = await this.client.get(`/public/api/projects/${enc}/`,);
		return this.client.safeParse(ProjectDetailsSchema, raw, "projects.get",);
	}

	/** Diagnose project health using bounded, read-only DSS checks. */
	async doctor(projectKey?: string,): Promise<ProjectDoctorResult> {
		return runProjectDoctor(
			this.client,
			requirePathSegment(this.resolveProjectKey(projectKey,), "projectKey",),
		);
	}

	/** Get metadata (tags, custom fields, checklists) for a project. */
	async metadata(projectKey?: string,): Promise<ProjectMetadata> {
		const enc = this.enc(projectKey,);
		const raw = await this.client.get(`/public/api/projects/${enc}/metadata`,);
		return this.client.safeParse(ProjectMetadataSchema, raw, "projects.metadata",);
	}

	/**
	 * Replace project metadata with the supplied full object.
	 *
	 * DSS PUT semantics replace the whole metadata object: pass a metadata
	 * object obtained from {@link metadata}, edit it, and send it back — fields
	 * absent from the payload are removed from the project.
	 */
	async setMetadata(projectKey: string | undefined, metadata: ProjectMetadata,): Promise<void> {
		await this.client.putVoid(
			`/public/api/projects/${this.enc(projectKey,)}/metadata`,
			metadata,
		);
	}

	/**
	 * Push the project to a Git remote already declared in DSS (per-project Git
	 * mode): POST /actions/push-to-git-remote?remote=. The project-git family
	 * covers branches, commits, pulls, and remotes.
	 */
	async pushToGitRemote(remote: string, projectKey?: string,): Promise<void> {
		await this.client.post(
			`/public/api/projects/${this.enc(projectKey,)}/actions/push-to-git-remote?remote=${
				encodeURIComponent(remote,)
			}`,
		);
	}

	/**
	 * Get the testing status of a project: the worst outcome across the last
	 * runs of its test scenarios. On an Automation node, `bundleId` restricts
	 * the runs to those made while that bundle was active.
	 */
	async getTestingStatus(
		projectKey?: string,
		bundleId?: string,
	): Promise<Record<string, unknown>> {
		return this.client.get<Record<string, unknown>>(
			this.testScenarioRoute(projectKey, "testing-status", bundleId,),
		);
	}

	/**
	 * Fetch the report of the latest test-scenario runs as text: JUnit XML by
	 * default, an HTML page for `format: "html"`. On an Automation node,
	 * `bundleId` selects the bundle; otherwise the active bundle is reported.
	 */
	async getTestScenarioRunsReport(
		projectKey?: string,
		options: TestScenarioRunsReportOptions = {},
	): Promise<string> {
		return this.client.getText(
			this.testScenarioRoute(projectKey, testReportRoute(options,), options.bundleId,),
		);
	}

	/**
	 * Download the latest test-scenario runs report to a local file and return
	 * the byte count written. The file is only published once complete.
	 */
	async downloadTestScenarioRunsReport(
		filePath: string,
		projectKey?: string,
		options: TestScenarioRunsReportOptions = {},
	): Promise<number> {
		const res = await this.client.stream(
			this.testScenarioRoute(projectKey, testReportRoute(options,), options.bundleId,),
		);
		if (!res.body) {
			throw unexpectedResponseError(
				"projects.downloadTestScenarioRunsReport response did not include a body",
			);
		}
		return writeResponseToFile(filePath, res,);
	}

	private testScenarioRoute(
		projectKey: string | undefined,
		route: string,
		bundleId: string | undefined,
	): string {
		const query = bundleId === undefined ? "" : `?bundleId=${encodeURIComponent(bundleId,)}`;
		return `/public/api/projects/${this.enc(projectKey,)}/scenarios/${route}${query}`;
	}

	/** Get project-level tags (tag name → {color?}). */
	async tags(projectKey?: string,): Promise<ProjectTags> {
		const enc = this.enc(projectKey,);
		const raw = await this.client.get(`/public/api/projects/${enc}/tags`,);
		return this.client.safeParse(ProjectTagsSchema, raw, "projects.tags",);
	}

	/**
	 * Replace project-level tags with the supplied full object.
	 *
	 * DSS PUT semantics replace the whole tags dictionary: pass a tags object
	 * obtained from {@link tags}, edit it, and send it back — tags absent from
	 * the payload are removed from the project.
	 */
	async setTags(projectKey: string | undefined, tags: ProjectTags,): Promise<void> {
		await this.client.putVoid(
			`/public/api/projects/${this.enc(projectKey,)}/tags`,
			tags,
		);
	}

	/** Get the raw flow graph for a project. */
	async flow(projectKey?: string,): Promise<unknown> {
		const enc = this.enc(projectKey,);
		return this.client.get(`/public/api/projects/${enc}/flow/graph/`,);
	}

	/**
	 * Normalized flow topology (nodes and edges, no metadata lookups) plus its
	 * stable fingerprint, excluding visual metadata.
	 */
	async flowTopology(
		projectKey?: string,
	): Promise<{ graph: NormalizedFlowMap; topologyFingerprint: string; }> {
		const pk = this.resolveProjectKey(projectKey,);
		const graph = normalizeFlowGraph(await this.flow(pk,), pk,);
		return { graph, topologyFingerprint: flowTopologyFingerprint(graph,), };
	}

	/** Compute a stable fingerprint of flow nodes and edges, excluding visual metadata. */
	async topologyFingerprint(projectKey?: string,): Promise<string> {
		return (await this.flowTopology(projectKey,)).topologyFingerprint;
	}

	/**
	 * Build a normalized, optionally truncated flow map for a project.
	 *
	 * Fetches the flow graph and supplementary metadata (datasets, recipes,
	 * managed folders) in parallel. Each metadata fetch runs under a total
	 * `timeoutMs` budget: when the budget expires the in-flight request is
	 * aborted and the map is returned without that metadata, reported as a
	 * warning.
	 */
	async map(opts?: FlowMapOptions & { projectKey?: string; },): Promise<FlowMapResult> {
		const enc = this.enc(opts?.projectKey,);
		const pk = this.resolveProjectKey(opts?.projectKey,);
		const timeoutMs = DEFAULT_METADATA_TIMEOUT_MS;

		const [rawGraph, foldersMeta, datasetsMeta, recipesMeta, zonesMeta,] = await Promise.all([
			this.client.get(`/public/api/projects/${enc}/flow/graph/`,),
			fetchWithTimeout(
				"Managed folders",
				timeoutMs,
				(getOptions,) =>
					this.client.get<Array<{ id?: string; name?: string; }>>(
						`/public/api/projects/${enc}/managedfolders/`,
						getOptions,
					),
			),
			fetchWithTimeout(
				"Datasets",
				timeoutMs,
				(getOptions,) =>
					this.client.get<Array<{ name?: string; }>>(
						`/public/api/projects/${enc}/datasets/`,
						getOptions,
					),
			),
			fetchWithTimeout(
				"Recipes",
				timeoutMs,
				(getOptions,) =>
					this.client.get<Array<{ name?: string; }>>(
						`/public/api/projects/${enc}/recipes/`,
						getOptions,
					),
			),
			fetchWithTimeout(
				"Flow zones",
				timeoutMs,
				(getOptions,) => this.client.flowZones.list(pk, getOptions,),
			),
		],);

		// Build folder name lookup
		const folderNamesById: Record<string, string> = {};
		const allFolderIds: string[] = [];
		for (const f of foldersMeta.value ?? []) {
			if (!f.id || f.id.length === 0) continue;
			allFolderIds.push(f.id,);
			folderNamesById[f.id] = f.name ?? f.id;
		}

		const allDatasetNames = (datasetsMeta.value ?? [])
			.map((d,) => d.name,)
			.filter((n,): n is string => typeof n === "string" && n.length > 0,);

		const allRecipeNames = (recipesMeta.value ?? [])
			.map((r,) => r.name,)
			.filter((n,): n is string => typeof n === "string" && n.length > 0,);

		// Normalize the flow graph
		const normalizedBase = normalizeFlowGraph(rawGraph, pk, {
			folderNamesById,
			allDatasetNames,
			allRecipeNames,
			allFolderIds,
		},);

		// Append any metadata fetch warnings
		const metadataWarnings = [
			foldersMeta.warning,
			datasetsMeta.warning,
			recipesMeta.warning,
			zonesMeta.warning,
		].filter((w,): w is string => typeof w === "string" && w.length > 0,);

		const normalized = metadataWarnings.length > 0
			? {
				...normalizedBase,
				warnings: [...normalizedBase.warnings, ...metadataWarnings,],
			}
			: normalizedBase;

		// Truncate
		const effectiveMaxNodes = opts?.maxNodes ?? DEFAULT_MAX_NODES;
		const effectiveMaxEdges = opts?.maxEdges ?? DEFAULT_MAX_EDGES;
		const topologyFingerprint = flowTopologyFingerprint(normalizeFlowGraph(rawGraph, pk,),);
		const { map, truncation, } = truncateFlowMap(normalized, effectiveMaxNodes, effectiveMaxEdges,);
		const analyzed = analyzeFlowMap(map, zonesMeta.value ?? [], {
			topologyFingerprint,
			truncated: truncation.truncated,
		},);

		const result: FlowMapResult = { map: analyzed, truncation, };
		if (opts?.render) result.rendering = renderFlowMap(analyzed, opts.render,);
		if (opts?.includeRaw) {
			result.raw = rawGraph;
		}
		return result;
	}
}
