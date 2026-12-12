import type { DataikuClient, DataikuClientResponseMeta, } from "../client.js";
import { ClientValidationError, DataikuError, } from "../errors.js";
import { isRecord, } from "../utils/records.js";
import { sanitizeSecrets, } from "../utils/secret-sanitize.js";
import { BaseResource, requirePathSegment, } from "./base.js";

const API = "/public/api";
const AUTH = `${API}/auth/info`;
const PROJECTS = `${API}/projects/`;
const CONNECTION_NAMES = `${API}/connections/get-names/?type=all`;
const ADMIN_CONNECTIONS = `${API}/admin/connections`;
const CODE_ENVS = `${API}/admin/code-envs/`;
const GENERAL_SETTINGS = `${API}/admin/general-settings`;
const LICENSE = `${API}/admin/licensing/status`;
const REQUEST_OPTIONS = { noRetry: true, timeoutMs: 10_000, } as const;
const MAX_ITEMS = 100;
const MAX_TEXT = 200;

export type EnvironmentStatus =
	| "available"
	| "partial"
	| "permission_denied"
	| "not_available"
	| "not_found"
	| "unknown"
	| "error"
	| "skipped";

export interface EnvironmentSource {
	method: "GET";
	path: string;
	outcome: "ok" | "permission_denied" | "not_found" | "error" | "unexpected_response";
	httpStatus?: number;
}

export interface EnvironmentSection<T,> {
	status: EnvironmentStatus;
	sources: EnvironmentSource[];
	data?: T;
	truncated?: true;
	nextActions: string[];
}

interface Projection<T,> {
	data: T;
	truncated?: true;
	partial?: true;
}

type PermissionStatus = "granted" | "denied" | "unknown";

interface ConnectionAccess {
	name: string;
	listedForCaller?: true;
	type?: string;
	usableBy?: string;
	credentialsMode?: string;
	allowWrite?: boolean;
	allowManagedDatasets?: boolean;
	allowManagedFolders?: boolean;
	allowedGroups?: string[];
}

interface Probe {
	source: EnvironmentSource;
	data?: unknown;
	meta?: DataikuClientResponseMeta;
}

interface VersionData {
	dssVersion?: string;
	dssApiVersion?: string;
	observedVersions: {
		path: string;
		dssVersion?: string;
		dssApiVersion?: string;
	}[];
}

interface IdentityData {
	authSource?: string;
	authIdentifier?: string;
	userProfile?: string;
	groups?: string[];
}

interface ConnectionsData {
	access: "caller_and_admin" | "names_only" | "admin_only";
	items: ConnectionAccess[];
}

interface CodeEnvData {
	envName: string;
	envLang?: string;
	deploymentMode?: string;
}

interface ExecutionSettings {
	enabled?: boolean;
	executionConfigs?: { name: string; type?: string; }[];
}

interface ComputeData {
	container?: ExecutionSettings;
	spark?: ExecutionSettings;
}

type LicenseFlags = Partial<Record<(typeof LICENSE_FLAGS)[number], boolean>>;

interface LicenseData {
	flags: LicenseFlags;
	base: LicenseFlags;
	features: LicenseFlags;
	/** Entitlements for the authenticated profile, not the caller's effective permissions. */
	profile?: {
		userProfile: string;
		capabilities: Partial<Record<(typeof PROFILE_FLAGS)[number], boolean>>;
	};
}

interface ProjectDefaults {
	python?: { mode?: string; envName?: string; };
	r?: { mode?: string; envName?: string; };
	container?: { containerMode?: string; containerConf?: string; };
}

/** A bounded snapshot of reported metadata, not a runtime or mutation test. */
export interface EnvironmentReport {
	readOnly: true;
	generatedAt: string;
	projectKey: string | null;
	projectKeySource: "argument" | "client_default" | null;
	summary: Record<EnvironmentStatus, number>;
	version: EnvironmentSection<VersionData>;
	identity: EnvironmentSection<IdentityData>;
	permissions: EnvironmentSection<{
		checks: Record<string, PermissionStatus>;
		accessibleProjectCount?: number;
	}>;
	connections: EnvironmentSection<ConnectionsData>;
	codeEnvs: EnvironmentSection<CodeEnvData[]>;
	compute: EnvironmentSection<ComputeData>;
	license: EnvironmentSection<LicenseData>;
	project: EnvironmentSection<{
		projectKey: string;
		name?: string;
		defaults?: ProjectDefaults;
	}>;
	nextActions: string[];
}

function text(value: unknown,): string | undefined {
	// Never print prose, embedded URLs, or fragments of oversized values as metadata.
	return typeof value === "string" && value.length <= MAX_TEXT && value.trim()
			&& !/[\x00-\x1f\x7f]|:\/\//.test(value,)
		? value
		: undefined;
}

function strings<K extends string,>(
	record: Record<string, unknown>,
	keys: readonly K[],
): Partial<Record<K, string>> {
	const result: Partial<Record<K, string>> = {};
	for (const key of keys) {
		const value = text(record[key],);
		if (value !== undefined) result[key] = value;
	}
	return result;
}

function booleans<K extends string,>(
	record: Record<string, unknown>,
	keys: readonly K[],
): Partial<Record<K, boolean>> {
	const result: Partial<Record<K, boolean>> = {};
	for (const key of keys) {
		const value = record[key];
		if (typeof value === "boolean") result[key] = value;
	}
	return result;
}

function list<T,>(values: unknown[], map: (item: unknown,) => T | undefined,): Projection<T[]> {
	const data: T[] = [];
	let partial = false;
	for (let index = 0; index < Math.min(values.length, MAX_ITEMS,); index++) {
		const item = map(values[index],);
		if (item === undefined) partial = true;
		else data.push(item,);
	}
	return {
		data,
		...(partial ? { partial: true, } : {}),
		...(values.length > MAX_ITEMS ? { truncated: true, } : {}),
	};
}

function classifiedSource(path: string, error: unknown,): EnvironmentSource {
	const source: EnvironmentSource = { method: "GET", path, outcome: "error", };
	if (!(error instanceof DataikuError)) return source;
	if (error.status > 0) source.httpStatus = error.status;
	if (error.category === "unexpected_response" || /^\s*</u.test(error.body,)) {
		source.outcome = "unexpected_response";
	} else if (error.status === 401 || error.status === 403) source.outcome = "permission_denied";
	else if (error.status === 404 || error.status === 405) source.outcome = "not_found";
	return source;
}

function actionFor(source: EnvironmentSource,): string | undefined {
	if (source.outcome === "ok") return undefined;
	const route = `${source.method} ${source.path}`;
	if (source.outcome === "permission_denied") {
		return source.path.startsWith(`${API}/admin/`,)
			? `Ask a DSS administrator to check ${route}; this credential was refused.`
			: `Verify the API key and its access to ${route}.`;
	}
	if (source.outcome === "not_found") {
		return `Verify ${route} is exposed by this DSS version and that the requested resource exists.`;
	}
	if (source.outcome === "unexpected_response") {
		return `Check the DSS URL and any proxy or SSO gateway; ${route} did not return the expected API response.`;
	}
	return `Check DSS connectivity and retry ${route}; this probe did not establish availability.`;
}

function section<T,>(
	probes: Probe[],
	projection?: Projection<T>,
	missing = "DSS did not return recognized metadata for this section; verify it in the DSS UI.",
): EnvironmentSection<T> {
	const sources = probes.map((probe,) => probe.source,);
	const nextActions = sources.flatMap((source,) => actionFor(source,) ?? [],);
	let status: EnvironmentStatus;
	if (projection) {
		status =
			projection.partial || projection.truncated || sources.some((source,) => source.outcome !== "ok",)
				? "partial"
				: "available";
		if (projection.partial) nextActions.push(missing,);
		if (projection.truncated) {
			nextActions.push(
				"The report capped this listing; use the corresponding DSS list view for all entries.",
			);
		}
	} else if (sources.some((source,) => source.outcome === "ok",)) {
		status = "unknown";
		nextActions.push(missing,);
	} else if (sources.every((source,) => source.outcome === "not_found",)) status = "not_available";
	else if (sources.every((source,) => source.outcome === "permission_denied",)) {
		status = "permission_denied";
	} else if (
		sources.every((source,) =>
			source.outcome === "permission_denied" || source.outcome === "not_found",
		)
	) status = "unknown";
	else status = "error";
	return {
		status,
		sources,
		nextActions,
		...(projection ? { data: projection.data, } : {}),
		...(projection?.truncated ? { truncated: true, } : {}),
	};
}

function versionValue(value: unknown,): string | undefined {
	return typeof value === "string" && /^[0-9][0-9A-Za-z.+_-]{0,63}$/.test(value,)
		? value
		: undefined;
}

function versionData(probes: Probe[],) {
	const observedVersions = probes.flatMap(({ source, meta, },) => {
		const dssVersion = versionValue(meta?.dssVersion,);
		const dssApiVersion = versionValue(meta?.dssApiVersion,);
		return dssVersion || dssApiVersion ? [{ path: source.path, dssVersion, dssApiVersion, },] : [];
	},);
	const versions = new Set(observedVersions.flatMap((x,) => x.dssVersion ?? [],),);
	const apiVersions = new Set(observedVersions.flatMap((x,) => x.dssApiVersion ?? [],),);
	return {
		dssVersion: versions.size === 1 ? versions.values().next().value : undefined,
		dssApiVersion: apiVersions.size === 1 ? apiVersions.values().next().value : undefined,
		observedVersions,
	};
}

function identityData(raw: unknown,) {
	if (!isRecord(raw,)) return undefined;
	const data = strings(raw, ["authSource", "authIdentifier", "userProfile",],);
	const groups = Array.isArray(raw["groups"],) ? list(raw["groups"], text,) : undefined;
	if (!groups && !Object.keys(data,).length) return undefined;
	return {
		data: { ...data, ...(groups ? { groups: groups.data, } : {}), },
		truncated: groups?.truncated,
		partial: groups?.partial,
	};
}

function connectionData(
	names: Probe,
	definitions: Probe,
): Projection<ConnectionsData> | undefined {
	const visible = Array.isArray(names.data,) ? list(names.data, text,) : undefined;
	const dictionary = isRecord(definitions.data,) ? definitions.data : undefined;
	if (!visible && !dictionary) return undefined;
	const items = new Map<string, ConnectionAccess>();
	let truncated = visible?.truncated;
	let partial = visible?.partial;
	for (const name of visible?.data ?? []) items.set(name, { name, listedForCaller: true, },);
	if (dictionary) {
		let inspected = 0;
		for (const name in dictionary) {
			if (!Object.hasOwn(dictionary, name,)) continue;
			if (inspected++ >= MAX_ITEMS) {
				truncated = true;
				break;
			}
			if (!items.has(name,) && items.size >= MAX_ITEMS) {
				truncated = true;
				continue;
			}
			const record = dictionary[name];
			const safeName = text(name,);
			if (!safeName || !isRecord(record,)) {
				partial = true;
				continue;
			}
			const groups = Array.isArray(record["allowedGroups"],)
				? list(record["allowedGroups"], text,)
				: undefined;
			items.set(name, {
				...items.get(name,),
				name: safeName,
				...strings(record, ["type", "usableBy", "credentialsMode",],),
				...booleans(record, ["allowWrite", "allowManagedDatasets", "allowManagedFolders",],),
				...(groups ? { allowedGroups: groups.data, } : {}),
			},);
			if (groups?.truncated) truncated = true;
			if (groups?.partial) partial = true;
		}
	}
	return {
		data: {
			access: visible ? (dictionary ? "caller_and_admin" : "names_only") : "admin_only",
			items: [...items.values(),],
		},
		truncated,
		partial,
	};
}

function codeEnvData(raw: unknown,): Projection<CodeEnvData[]> | undefined {
	if (!Array.isArray(raw,)) return undefined;
	return list(raw, (value,) => {
		if (!isRecord(value,)) return undefined;
		const envName = text(value["envName"],);
		if (!envName) return undefined;
		return { envName, ...strings(value, ["envLang", "deploymentMode",],), };
	},);
}

function executionSettings(raw: unknown,): Projection<ExecutionSettings> | undefined {
	if (!isRecord(raw,)) return undefined;
	const enabled = booleans(raw, ["enabled",],);
	const configs = Array.isArray(raw["executionConfigs"],)
		? list(raw["executionConfigs"], (value,) => {
			if (!isRecord(value,)) return undefined;
			const name = text(value["name"],);
			return name ? { name, ...strings(value, ["type",],), } : undefined;
		},)
		: undefined;
	if (enabled.enabled === undefined && !configs) return undefined;
	return {
		data: { ...enabled, ...(configs ? { executionConfigs: configs.data, } : {}), },
		partial: configs?.partial,
		truncated: configs?.truncated,
	};
}

function computeData(raw: unknown,): Projection<ComputeData> | undefined {
	if (!isRecord(raw,)) return undefined;
	const container = executionSettings(raw["containerSettings"],);
	const spark = executionSettings(raw["sparkSettings"],);
	if (!container && !spark) return undefined;
	return {
		data: { container: container?.data, spark: spark?.data, },
		partial: !container || !spark || container.partial || spark.partial ? true as const : undefined,
		truncated: container?.truncated ?? spark?.truncated,
	};
}

// Read only explicitly named license metadata, not arbitrary fields in the
// commercial license, identifiers, customer information, or signed payloads.
const LICENSE_FLAGS = [
	"hasLicense",
	"expired",
	"valid",
	"automation",
	"apiNode",
	"apiDeployer",
	"projectDeployer",
	"kubernetes",
	"spark",
	"llmMesh",
	"businessApps",
	"dataQuality",
	"featureStore",
	"dssLicensed",
	"ldapAllowed",
	"ssoAllowed",
	"userSecurityAllowed",
	"multiUserSecurityAllowed",
	"sparkAllowed",
	"sparkMLLibAllowed",
	"apiNodeAllowed",
	"bundlesAllowed",
	"advancedScenarioStepsAllowed",
	"temporalTriggerAllowed",
	"allScenarioTriggersAllowed",
	"allScenarioReportersAllowed",
	"advancedMetricsChecksAllowed",
	"advancedLLMMeshAllowed",
	"governAllowed",
	"governBlueprintDesignerAllowed",
	"storiesAllowed",
	"projectStandardsAllowed",
	"enterpriseProjectsAllowed",
	"businessAppsAllowed",
] as const;

const PROFILE_FLAGS = [
	"mayAdmin",
	"mayRegularCode",
	"maySQL",
	"mayGitInProjectLibraries",
	"mayWebapps",
	"mayCodeStudios",
	"mayWritePlugins",
	"mayVisualML",
	"mayAdvancedVisualML",
	"mayEDA",
	"mayLLMMeshPoweredRecipes",
	"mayBasicLLMMesh",
	"mayFullLLMMesh",
	"mayReviewAgent",
	"mayReadProjectContent",
	"mayWriteProjectContent",
	"mayWriteDashboards",
	"mayWriteWiki",
	"mayReadGovern",
	"mayWriteGovern",
	"mayReadStories",
	"mayWriteStories",
	"mayAccessAI",
	"mayCreateGovernBlueprints",
	"mayCreateManualBusinessKPIsForAgentManagement",
	"mayDirectlyWriteProjectContentForAgentManagement",
] as const;

function licenseData(raw: unknown, userProfile?: string,): Projection<LicenseData> | undefined {
	if (!isRecord(raw,)) return undefined;
	const flags = booleans(raw, LICENSE_FLAGS,);
	const base = isRecord(raw["base"],) ? booleans(raw["base"], LICENSE_FLAGS,) : {};
	const features = isRecord(raw["features"],) ? booleans(raw["features"], LICENSE_FLAGS,) : {};
	const data: LicenseData = { flags, base, features, };
	const profiles = isRecord(raw["limits"],) ? raw["limits"]["licensedProfiles"] : undefined;
	if (userProfile && isRecord(profiles,) && Object.hasOwn(profiles, userProfile,)) {
		const profile = profiles[userProfile];
		if (isRecord(profile,)) {
			const capabilities = booleans(profile, PROFILE_FLAGS,);
			if (Object.keys(capabilities,).length) data.profile = { userProfile, capabilities, };
		}
	}
	if (!data.profile && ![flags, base, features,].some(value => Object.keys(value,).length,)) {
		return undefined;
	}
	return { data, };
}

function projectDefaults(raw: unknown,) {
	const settings = isRecord(raw,) && isRecord(raw["settings"],) ? raw["settings"] : undefined;
	if (!settings) return undefined;
	const codeEnvs = settings["codeEnvs"];
	const env = (value: unknown,) =>
		isRecord(value,) ? strings(value, ["mode", "envName",],) : undefined;
	return {
		python: isRecord(codeEnvs,) ? env(codeEnvs["python"],) : undefined,
		r: isRecord(codeEnvs,) ? env(codeEnvs["r"],) : undefined,
		container: isRecord(settings["container"],)
			? strings(settings["container"], ["containerMode", "containerConf",],)
			: undefined,
	};
}

function permission({ source, }: Probe,): PermissionStatus {
	if (source.outcome === "ok") return "granted";
	return source.outcome === "permission_denied" ? "denied" : "unknown";
}

export class EnvironmentResource extends BaseResource {
	constructor(client: DataikuClient, private readonly apiKey?: string,) {
		super(client,);
	}

	private async probe(path: string, validate: (data: unknown,) => boolean,): Promise<Probe> {
		try {
			const { data, meta, } = await this.client.getWithMetadata(path, REQUEST_OPTIONS,);
			return validate(data,)
				? { source: { method: "GET", path, outcome: "ok", }, data, meta, }
				: { source: { method: "GET", path, outcome: "unexpected_response", }, meta, };
		} catch (error) {
			return { source: classifiedSource(path, error,), };
		}
	}

	/** Read only documented metadata; no connection, job, or compute tests run. */
	async report(projectKey?: string,): Promise<EnvironmentReport> {
		let selectedKey: string | null = null;
		let projectKeySource: EnvironmentReport["projectKeySource"] = null;
		if (projectKey !== undefined) {
			selectedKey = requirePathSegment(
				this.resolveProjectKey(requirePathSegment(projectKey, "projectKey",),),
				"projectKey",
			);
			projectKeySource = "argument";
		} else {
			try {
				selectedKey = requirePathSegment(this.resolveProjectKey(), "projectKey",);
				projectKeySource = "client_default";
			} catch (error) {
				if (!(error instanceof ClientValidationError) || error.code !== "missing_required_flag") {
					throw error;
				}
			}
		}
		const projectPath = selectedKey === null
			? undefined
			: `${PROJECTS}${encodeURIComponent(selectedKey,)}`;
		const [auth, projects, names, definitions, envs, general, licensing, projectRead, settings,] =
			await Promise.all([
				this.probe(AUTH, isRecord,),
				this.probe(PROJECTS, Array.isArray,),
				this.probe(CONNECTION_NAMES, Array.isArray,),
				this.probe(ADMIN_CONNECTIONS, isRecord,),
				this.probe(CODE_ENVS, Array.isArray,),
				this.probe(GENERAL_SETTINGS, isRecord,),
				this.probe(LICENSE, isRecord,),
				projectPath && this.probe(`${projectPath}/`, isRecord,),
				projectPath && this.probe(`${projectPath}/settings`, isRecord,),
			],);
		const required = [auth, projects, names, definitions, envs, general, licensing,];
		const optional = projectRead && settings ? [projectRead, settings,] : [];
		if (
			[...required, ...optional,].every(({ source, },) =>
				source.outcome === "error" && source.httpStatus === undefined,
			)
		) {
			throw new DataikuError(
				0,
				"Network Error",
				"None of the bounded environment probes returned an HTTP response.",
			);
		}

		const version = section<VersionData>(
			[auth, projects,],
			undefined,
			"DSS-Version was not confirmed. Check the DSS About page and whether a proxy removes the version header.",
		);
		const versions = versionData([auth, projects,],);
		if (versions.observedVersions.length > 0) {
			version.status = versions.dssVersion === undefined ? "unknown" : "available";
			if (versions.dssVersion !== undefined) version.nextActions = [];
			else {
				version.nextActions.push(
					"Compare the reported DSS-Version headers and verify that the requests reached the same DSS instance.",
				);
			}
		}

		const checked = {
			listProjects: projects,
			listConnectionNames: names,
			readAdminConnections: definitions,
			readCodeEnvs: envs,
			readGeneralSettings: general,
			readLicenseStatus: licensing,
			...(projectRead && settings ? { readProject: projectRead, readProjectSettings: settings, } : {}),
		};
		const checks = Object.fromEntries(
			Object.entries(checked,).map(([name, probe,],) => [name, permission(probe,),],),
		);
		const permissions = section(Object.values(checked,), {
			data: {
				checks,
				...(Array.isArray(projects.data,) ? { accessibleProjectCount: projects.data.length, } : {}),
			},
		},);
		// An explicit refusal is still a known answer to a permission check.
		const knownChecks = Object.values(checks,).filter((status,) => status !== "unknown",).length;
		permissions.status = knownChecks === 0
			? "unknown"
			: knownChecks < Object.keys(checks,).length
			? "partial"
			: "available";
		const project = projectRead && settings && selectedKey !== null
			? section(
				[projectRead, settings,],
				projectRead.data || settings.data
					? {
						data: {
							projectKey: selectedKey,
							name: isRecord(projectRead.data,) ? text(projectRead.data["name"],) : undefined,
							defaults: projectDefaults(settings.data,),
						},
					}
					: undefined,
			)
			: {
				status: "skipped" as const,
				sources: [],
				nextActions: ["Pass --project-key KEY to add project metadata.",],
			};
		if (project.status === "not_available" && projectRead && projectRead.source.httpStatus === 404) {
			project.status = "not_found";
		}
		const identity = section([auth,], identityData(auth.data,),);
		const sections = {
			version: { ...version, ...(versions.observedVersions.length ? { data: versions, } : {}), },
			identity,
			permissions,
			connections: section([names, definitions,], connectionData(names, definitions,),),
			codeEnvs: section([envs,], codeEnvData(envs.data,),),
			compute: section(
				[general,],
				computeData(general.data,),
				"Ask a DSS administrator to verify container and Spark execution settings in Administration. Missing metadata does not prove that compute is disabled.",
			),
			license: section(
				[licensing,],
				licenseData(licensing.data, identity.data?.userProfile,),
				"Check Administration > License for feature entitlements not disclosed by the API.",
			),
			project,
		};
		const summary: EnvironmentReport["summary"] = {
			available: 0,
			partial: 0,
			permission_denied: 0,
			not_available: 0,
			not_found: 0,
			unknown: 0,
			error: 0,
			skipped: 0,
		};
		const nextActions = new Set<string>();
		for (const part of Object.values(sections,)) {
			summary[part.status]++;
			for (const action of part.nextActions) nextActions.add(action,);
		}
		const report: EnvironmentReport = {
			readOnly: true,
			generatedAt: new Date().toISOString(),
			projectKey: selectedKey,
			projectKeySource,
			summary,
			...sections,
			nextActions: [...nextActions,],
		};
		return this.apiKey
			? sanitizeSecrets(report, { sensitiveKeys: {}, secrets: [this.apiKey,], anyUrlScheme: true, },)
			: report;
	}
}
