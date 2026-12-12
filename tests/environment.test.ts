import { describe, expect, it, } from "bun:test";
import { mkdtempSync, rmdirSync, } from "node:fs";
import { tmpdir, } from "node:os";
import { join, } from "node:path";
import { DataikuClient, } from "../src/client.js";
import type { EnvironmentReport, } from "../src/resources/environment.js";
import { dss, readBody, sendJson, withCliServer, } from "./cli/_harness.js";

const ROOT = "/public/api";
const AUTH = `${ROOT}/auth/info`;
const PROJECTS = `${ROOT}/projects/`;
const NAMES = `${ROOT}/connections/get-names/?type=all`;
const CONNECTIONS = `${ROOT}/admin/connections`;
const CODE_ENVS = `${ROOT}/admin/code-envs/`;
const GENERAL = `${ROOT}/admin/general-settings`;
const LICENSE = `${ROOT}/admin/licensing/status`;
const INSTANCE_ROUTES = [AUTH, PROJECTS, NAMES, CONNECTIONS, CODE_ENVS, GENERAL, LICENSE,];
const KEY = "fake-environment-echoed-api-key";
const secrets = {
	auth: "mock-auth-secret",
	header: "mock-other-response-header-secret",
	project: "mock-project-variable-secret",
	connection: "mock-connection-password",
	codeEnv: "mock-code-env-install-secret",
	compute: "mock-compute-config-secret",
	license: "mock-license-signature",
	projectSettings: "mock-project-settings-secret",
	error: "mock-api-error-secret",
};

type Fixture = {
	body: unknown;
	status?: number;
	headers?: Record<string, string>;
	html?: string;
};

type SeenRequest = { method: string | undefined; path: string; body: string; };

async function withEnvironment(
	fixtures: Record<string, Fixture>,
	run: (client: DataikuClient, seen: SeenRequest[], url: string,) => Promise<void>,
): Promise<void> {
	const seen: SeenRequest[] = [];
	await withCliServer(async (req, res,) => {
		const path = req.url ?? "";
		seen.push({ method: req.method, path, body: await readBody(req,), },);
		const reply = fixtures[path];
		if (!reply) return sendJson(res, { message: "No fixture for route", }, 404,);
		for (const [name, value,] of Object.entries(reply.headers ?? {},)) res.setHeader(name, value,);
		if (reply.html) {
			res.writeHead(reply.status ?? 200, { "Content-Type": "text/html", },);
			res.end(reply.html,);
		} else sendJson(res, reply.body, reply.status,);
	}, (url,) => run(new DataikuClient({ url, apiKey: KEY, retryMaxAttempts: 4, },), seen, url,),);
}

function expectReads(seen: SeenRequest[], routes: string[],): void {
	expect(seen.map(({ path, },) => path,).sort(),).toEqual([...routes,].sort(),);
	for (const { method, body, } of seen) {
		expect(method,).toBe("GET",);
		expect(body,).toBe("",);
	}
}

function expectNoSecrets(serialized: string,): void {
	for (const secret of [KEY, ...Object.values(secrets,),]) {
		expect(serialized,).not.toContain(secret,);
	}
}

const fixtures: Record<string, Fixture> = {
	[AUTH]: {
		body: {
			authIdentifier: "api:reader",
			authSource: "API_KEY",
			userProfile: "FULL_DESIGNER",
			groups: ["analysts",],
			secrets: [{ password: secrets.auth, },],
		},
		headers: { "DSS-Version": "15.0.1", "Authorization": secrets.header, },
	},
	[PROJECTS]: {
		body: [{ projectKey: "DEMO", variables: { mySecret: secrets.project, }, },],
		headers: { "DSS-Version": "15.0.1", "DSS-API-Version": "15.0.0", },
	},
	[NAMES]: { body: ["workspace",], },
	[CONNECTIONS]: {
		body: {
			workspace: {
				type: "S3",
				usableBy: "ALLOWED",
				allowWrite: false,
				allowManagedDatasets: true,
				allowedGroups: ["analysts",],
				params: { password: secrets.connection, server: "warehouse.example.com", },
			},
			adminOnly: { type: "Filesystem", usableBy: "NONE", },
		},
	},
	[CODE_ENVS]: {
		body: [{
			envName: "python-prod",
			envLang: "PYTHON",
			deploymentMode: "DESIGN_MANAGED",
			installEnv: { token: secrets.codeEnv, },
		},],
	},
	[GENERAL]: {
		body: {
			containerSettings: {
				enabled: true,
				executionConfigs: [{ name: "batch", type: "KUBERNETES", kubeToken: secrets.compute, },],
			},
			sparkSettings: { enabled: false, executionConfigs: [], },
			mailSettings: { password: secrets.compute, },
		},
	},
	[LICENSE]: {
		body: {
			base: { hasLicense: true, signature: secrets.license, licensee: "Confidential Company", },
			features: { llmMesh: false, businessApps: true, signature: secrets.license, },
		},
	},
};

const partialFixtures: Record<string, Fixture> = {
	[AUTH]: { ...fixtures[AUTH], headers: { "DSS-Version": "14.3.3", }, },
	[PROJECTS]: { body: [], },
	[NAMES]: fixtures[NAMES],
	[CONNECTIONS]: { body: { message: secrets.error, }, status: 403, },
	[CODE_ENVS]: { body: { message: secrets.error, }, status: 404, },
	[GENERAL]: { body: { message: secrets.error, }, status: 503, },
	[LICENSE]: { body: { message: secrets.error, }, status: 401, },
};

const PROJECT_KEY = "A/B+ C";
const PROJECT_PATH = `${PROJECTS}A%2FB%2B%20C`;

function checkPartialReport(report: EnvironmentReport,): void {
	expect(report.version.status,).toBe("available",);
	expect(report.version.data?.dssVersion,).toBe("14.3.3",);
	expect(report.connections.status,).toBe("partial",);
	expect(report.connections.data,).toEqual({
		access: "names_only",
		items: [{ name: "workspace", listedForCaller: true, },],
	},);
	expect(report.connections.sources,).toContainEqual({
		method: "GET",
		path: CONNECTIONS,
		outcome: "permission_denied",
		httpStatus: 403,
	},);
	expect(report.codeEnvs.status,).toBe("not_available",);
	expect(report.compute.status,).toBe("error",);
	expect(report.license.status,).toBe("permission_denied",);
	expect(report.permissions.data?.checks,).toMatchObject({
		listProjects: "granted",
		readAdminConnections: "denied",
		readCodeEnvs: "unknown",
		readGeneralSettings: "unknown",
		readLicenseStatus: "denied",
	},);
	expect(report.nextActions.join("\n",),).toContain("Ask a DSS administrator",);
	expect(report.nextActions.join("\n",),).toContain(`GET ${CODE_ENVS}`,);
}

describe("read-only environment report", () => {
	it("reports source-backed version, connections, compute and license evidence without a project", async () => {
		await withEnvironment(fixtures, async (client, seen,) => {
			const report = await client.environment.report();
			expect(report.readOnly,).toBe(true,);
			expect(report.projectKey,).toBeNull();
			expect(report.project.status,).toBe("skipped",);
			expect(report.version.data,).toMatchObject({
				dssVersion: "15.0.1",
				dssApiVersion: "15.0.0",
				observedVersions: [
					{ path: AUTH, dssVersion: "15.0.1", },
					{ path: PROJECTS, dssVersion: "15.0.1", dssApiVersion: "15.0.0", },
				],
			},);
			expect(report.identity.data,).toEqual({
				authIdentifier: "api:reader",
				authSource: "API_KEY",
				userProfile: "FULL_DESIGNER",
				groups: ["analysts",],
			},);
			expect(report.permissions.data?.accessibleProjectCount,).toBe(1,);
			expect(report.permissions.data?.checks.readAdminConnections,).toBe("granted",);
			expect(report.connections.data,).toEqual({
				access: "caller_and_admin",
				items: [
					{
						name: "workspace",
						listedForCaller: true,
						type: "S3",
						usableBy: "ALLOWED",
						allowWrite: false,
						allowManagedDatasets: true,
						allowedGroups: ["analysts",],
					},
					{ name: "adminOnly", type: "Filesystem", usableBy: "NONE", },
				],
			},);
			expect(report.codeEnvs.data,).toEqual([{
				envName: "python-prod",
				envLang: "PYTHON",
				deploymentMode: "DESIGN_MANAGED",
			},],);
			expect(report.compute.data,).toEqual({
				container: { enabled: true, executionConfigs: [{ name: "batch", type: "KUBERNETES", },], },
				spark: { enabled: false, executionConfigs: [], },
			},);
			expect(report.license.data,).toEqual({
				flags: {},
				base: { hasLicense: true, },
				features: { llmMesh: false, businessApps: true, },
			},);
			const serialized = JSON.stringify(report,);
			expectNoSecrets(serialized,);
			expect(serialized,).not.toContain("Confidential Company",);
			expect(serialized,).not.toContain("warehouse.example.com",);
			expectReads(seen, INSTANCE_ROUTES,);
		},);
	});

	it("keeps DSS 15 feature flags and only the authenticated profile's license capabilities", async () => {
		const license = {
			base: { valid: true, },
			features: {
				dssLicensed: true,
				businessAppsAllowed: false,
				advancedScenarioStepsAllowed: true,
				sparkAllowed: true,
				ssoAllowed: "false",
				[secrets.license]: true,
			},
			limits: {
				licensedProfiles: {
					FULL_DESIGNER: {
						mayAdmin: false,
						mayVisualML: true,
						maySQL: "true",
						signed: secrets.license,
					},
					OTHER: { mayAdmin: true, mayWriteProjectContent: true, },
				},
			},
		};
		const source = { ...fixtures, [LICENSE]: { body: license, }, };
		await withEnvironment(source, async (client, seen,) => {
			const report = await client.environment.report();
			expect(report.license.data,).toEqual({
				flags: {},
				base: { valid: true, },
				features: {
					dssLicensed: true,
					businessAppsAllowed: false,
					advancedScenarioStepsAllowed: true,
					sparkAllowed: true,
				},
				profile: {
					userProfile: "FULL_DESIGNER",
					capabilities: { mayAdmin: false, mayVisualML: true, },
				},
			},);
			expect(report.permissions.data?.checks.readAdminConnections,).toBe("granted",);
			expectNoSecrets(JSON.stringify(report,),);
			expectReads(seen, INSTANCE_ROUTES,);
		},);
		await withEnvironment({ ...source, [AUTH]: { body: {}, status: 403, }, }, async (client,) => {
			const report = await client.environment.report();
			expect(report.license.data?.profile,).toBeUndefined();
			expect(report.license.data?.features.businessAppsAllowed,).toBe(false,);
			expectNoSecrets(JSON.stringify(report,),);
		},);
	});

	it("separates permission denial, a missing endpoint and a server error without retrying", async () => {
		await withEnvironment(partialFixtures, async (client, seen,) => {
			const report = await client.environment.report();
			checkPartialReport(report,);
			expectNoSecrets(JSON.stringify(report,),);
			expectReads(seen, INSTANCE_ROUTES,);
		},);
	});

	it("adds project defaults from bounded reads with an explicitly encoded project key", async () => {
		await withEnvironment({
			...fixtures,
			[`${PROJECT_PATH}/`]: { body: { name: "Operations", variables: { key: secrets.project, }, }, },
			[`${PROJECT_PATH}/settings`]: {
				body: {
					settings: {
						codeEnvs: {
							python: { mode: "EXPLICIT_ENV", envName: "python-prod", password: secrets.projectSettings, },
						},
						container: {
							containerMode: "EXPLICIT_CONTAINER",
							containerConf: "batch",
							secret: secrets.compute,
						},
						variables: { apiKey: secrets.projectSettings, },
					},
				},
			},
		}, async (client, seen,) => {
			const report = await client.environment.report(PROJECT_KEY,);
			expect(report.projectKeySource,).toBe("argument",);
			expect(report.project.data,).toMatchObject({
				projectKey: PROJECT_KEY,
				name: "Operations",
				defaults: {
					python: { mode: "EXPLICIT_ENV", envName: "python-prod", },
					container: { containerMode: "EXPLICIT_CONTAINER", containerConf: "batch", },
				},
			},);
			expect(report.permissions.data?.checks.readProject,).toBe("granted",);
			expect(report.permissions.data?.checks.readProjectSettings,).toBe("granted",);
			expectNoSecrets(JSON.stringify(report,),);
			await expect(client.environment.report("..",),).rejects.toThrow("URL normalization",);
			expectReads(seen, [...INSTANCE_ROUTES, `${PROJECT_PATH}/`, `${PROJECT_PATH}/settings`,],);
		},);
	});

	it("does not pick a version when the servers disagree or infer availability from an HTML proxy response", async () => {
		await withEnvironment({
			...fixtures,
			[AUTH]: { body: { authIdentifier: KEY, }, headers: { "DSS-Version": "14.3.3", }, },
			[GENERAL]: { body: {}, },
			[LICENSE]: { body: { base: { signature: secrets.license, }, }, },
			[CONNECTIONS]: { body: null, status: 403, html: `<html>${secrets.error}</html>`, },
		}, async (client,) => {
			const report = await client.environment.report();
			expect(report.version.status,).toBe("unknown",);
			expect(report.version.data?.dssVersion,).toBeUndefined();
			expect(report.version.data?.observedVersions.map((version,) => version.dssVersion,),).toEqual([
				"14.3.3",
				"15.0.1",
			],);
			expect(report.compute.status,).toBe("unknown",);
			expect(report.license.status,).toBe("unknown",);
			expect(report.permissions.data?.checks.readAdminConnections,).toBe("unknown",);
			expect(report.connections.sources[1]?.outcome,).toBe("unexpected_response",);
			expectNoSecrets(JSON.stringify(report,),);
		},);
	});

	it("bounds list output and labels both truncation and unknown version", async () => {
		await withEnvironment({
			...fixtures,
			[AUTH]: { body: { groups: [null, "analysts",], }, },
			[PROJECTS]: { body: [], },
			[NAMES]: { body: Array.from({ length: 140, }, (_, index,) => `connection-${index}`,), },
		}, async (client,) => {
			const report = await client.environment.report();
			expect(report.version.status,).toBe("unknown",);
			expect(report.version.data,).toBeUndefined();
			expect(report.connections.data?.items,).toHaveLength(100,);
			expect(report.connections.truncated,).toBe(true,);
			expect(report.identity.status,).toBe("partial",);
			expect(report.identity.data?.groups,).toEqual(["analysts",],);
		},);
	});

	it("does not convert refused reads into access or guessed features", async () => {
		const refused = Object.fromEntries(INSTANCE_ROUTES.map((path,) => [path, {
			body: { message: secrets.error, },
			status: 403,
		},],),);
		await withEnvironment(refused, async (_client, seen, url,) => {
			const client = new DataikuClient({ url, apiKey: KEY, projectKey: "PRIVATE", },);
			const report = await client.environment.report();
			expect(report.projectKeySource,).toBe("client_default",);
			expect(report.project.status,).toBe("not_found",);
			expect(report.version.data,).toBeUndefined();
			expect(report.identity.status,).toBe("permission_denied",);
			expect(report.permissions.data?.checks,).toEqual({
				listProjects: "denied",
				listConnectionNames: "denied",
				readAdminConnections: "denied",
				readCodeEnvs: "denied",
				readGeneralSettings: "denied",
				readLicenseStatus: "denied",
				readProject: "unknown",
				readProjectSettings: "unknown",
			},);
			expectNoSecrets(JSON.stringify(report,),);
			expectReads(seen, [...INSTANCE_ROUTES, `${PROJECTS}PRIVATE/`, `${PROJECTS}PRIVATE/settings`,],);
		},);
	});

	it("runs the actual CLI with and without a project, returning partial results as JSON", async () => {
		const configDir = mkdtempSync(join(tmpdir(), "dss-environment-test-",),);
		try {
			await withEnvironment(partialFixtures, async (_client, seen, url,) => {
				const args = ["environment", "report", "--url", url, "--api-key", KEY,];
				const options = { env: { DATAIKU_DISABLE_ENV: "1", DSS_CONFIG_DIR: configDir, }, };
				const result = await dss(args, options,);
				const report = JSON.parse(result.stdout,) as EnvironmentReport;
				checkPartialReport(report,);
				expect(report.projectKey,).toBeNull();
				expect(report.project.status,).toBe("skipped",);
				expectNoSecrets(result.stdout + result.stderr,);
				expectReads(seen, INSTANCE_ROUTES,);

				const projectResult = await dss([...args, "--project-key", "MISSING",], options,);
				const projectReport = JSON.parse(projectResult.stdout,) as EnvironmentReport;
				expect(projectReport.projectKey,).toBe("MISSING",);
				expect(projectReport.project.status,).toBe("not_found",);
				expect(projectReport.permissions.data?.checks.readProject,).toBe("unknown",);
				expectReads(seen.slice(INSTANCE_ROUTES.length,), [
					...INSTANCE_ROUTES,
					`${PROJECTS}MISSING/`,
					`${PROJECTS}MISSING/settings`,
				],);
			},);
		} finally {
			rmdirSync(configDir,);
		}
	});
});
