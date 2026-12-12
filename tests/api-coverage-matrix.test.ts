import { expect, it, } from "bun:test";
import { readFileSync, } from "node:fs";
import { createServer, } from "node:http";
import type { AddressInfo, } from "node:net";
import { join, } from "node:path";
import { buildCommandRegistry, } from "../src/cli/contract.js";
import { DataikuClient, } from "../src/client.js";
import * as sdk from "../src/index.js";

/**
 * docs/API-COVERAGE-DSS-15.{md,json} describe the same rows and claim every
 * mapping is machine-checked. This is that check: the JSON counts agree with
 * its rows, every CLI mapping names a registered action, and every SDK
 * mapping names a public method on an exported resource class.
 */
type Row = {
	section: string;
	method: string;
	uri: string;
	docAnchor: string;
	name: string;
	status: string;
	sdk: string[];
	cli: string[];
	verification?: string;
	deviation?: { sdkRequest: string; reason: string; evidence: string; };
};
type SdkOnly = { sdk: string; endpoints: string[]; viaCli: { sdk: string; cli: string[]; }[]; };
const docs = join(import.meta.dir, "..", "docs",);
const matrix = JSON.parse(readFileSync(join(docs, "API-COVERAGE-DSS-15.json",), "utf-8",),) as {
	meta: {
		officialEndpointRows: number;
		officialSections: number;
		officialDistinctMethodUriPairs: number;
		implementedOfficialRows: number;
		notImplementedOfficialRows: number;
		retrievedAt: string;
		cliResources: number;
		cliActions: number;
		cliApiResourceSubset: { resources: number; actions: number; metaCommands: string[]; };
	};
	sections: Record<string, Row[]>;
	sdkOnly: SdkOnly[];
};
const rows = Object.values(matrix.sections,).flat();

it("keeps the coverage matrix counts, CLI actions, and SDK methods real", () => {
	expect(rows.length,).toBe(matrix.meta.officialEndpointRows,);
	expect(rows.filter((row,) => row.status === "implemented",).length,).toBe(
		matrix.meta.implementedOfficialRows,
	);
	expect(rows.length - matrix.meta.implementedOfficialRows,).toBe(
		matrix.meta.notImplementedOfficialRows,
	);

	const registry = buildCommandRegistry();
	const unknownCli = rows.flatMap((row,) => row.cli,).filter((command,) => {
		const [, resource, action,] = command.split(" ",);
		return !resource || !action || registry[resource]?.[action] === undefined;
	},);
	expect([...new Set(unknownCli,),],).toEqual([],);

	const exported = sdk as unknown as Record<string, { prototype?: Record<string, unknown>; }>;
	const unknownSdk = rows.flatMap((row,) => row.sdk,).filter((method,) => {
		const [className, name,] = method.split(".",);
		return typeof exported[className]?.prototype?.[name] !== "function";
	},);
	expect([...new Set(unknownSdk,),],).toEqual([],);

	const markdown = readFileSync(join(docs, "API-COVERAGE-DSS-15.md",), "utf-8",);
	expect(markdown,).toContain(`**${matrix.meta.officialEndpointRows} entries`,);
	expect(markdown,).toContain(`**${matrix.meta.implementedOfficialRows} implemented**`,);

	// The catalogue totals both files quote are the registry's, not a dated snapshot.
	const { metaCommands, } = matrix.meta.cliApiResourceSubset;
	expect(metaCommands.filter((name,) => registry[name] === undefined,),).toEqual([],);
	const counted = { cliResources: 0, cliActions: 0, api: { resources: 0, actions: 0, }, };
	for (const [name, actions,] of Object.entries(registry,)) {
		const actionCount = Object.keys(actions,).length;
		counted.cliResources += 1;
		counted.cliActions += actionCount;
		if (!metaCommands.includes(name,)) {
			counted.api.resources += 1;
			counted.api.actions += actionCount;
		}
	}
	expect({
		cliResources: matrix.meta.cliResources,
		cliActions: matrix.meta.cliActions,
		api: {
			resources: matrix.meta.cliApiResourceSubset.resources,
			actions: matrix.meta.cliApiResourceSubset.actions,
		},
	},).toEqual(counted,);
	expect(markdown,).toContain(
		`**${matrix.meta.cliResources} resources / ${matrix.meta.cliActions} actions**`,
	);
	expect(markdown,).toContain(
		`**${matrix.meta.cliApiResourceSubset.resources} resources / ${matrix.meta.cliApiResourceSubset.actions} actions**`,
	);
});

it("lists every official operation once, with status and mappings that agree", () => {
	const { meta, } = matrix;
	expect(meta.retrievedAt,).toMatch(/^\d{4}-\d{2}-\d{2}$/,);
	expect(Object.keys(matrix.sections,).length,).toBe(meta.officialSections,);
	expect(new Set(rows.map((row,) => row.docAnchor,),).size,).toBe(rows.length,);
	const distinct = new Set(
		rows.map((row,) =>
			`${row.method} ${
				row.uri.replace(/\{\?[^}]*\}/g, "",).replace(/\{[^}]*\}/g, "{}",).replace(/\/$/, "",)
			}`,
		),
	);
	expect(distinct.size,).toBe(meta.officialDistinctMethodUriPairs,);
	for (const row of rows) {
		const implemented = row.status === "implemented";
		expect(implemented ? row.sdk.length > 0 : row.sdk.length === 0 && row.cli.length === 0, row.uri,)
			.toBe(true,);
		expect(implemented, `${row.method} ${row.uri} verification`,).toBe(
			row.verification !== undefined,
		);
		if (row.deviation) {
			expect(row.deviation.sdkRequest, row.uri,).not.toBe(`${row.method} ${row.uri}`,);
			expect(row.deviation.evidence.length > 0 && row.deviation.reason.length > 0, row.uri,).toBe(
				true,
			);
		}
	}
});

it("records SDK-only methods with the CLI actions that reach them", () => {
	const registry = buildCommandRegistry();
	const exported = sdk as unknown as Record<string, { prototype?: Record<string, unknown>; }>;
	for (const entry of matrix.sdkOnly) {
		const [className, name,] = entry.sdk.split(".",);
		expect(typeof exported[className]?.prototype?.[name], entry.sdk,).toBe("function",);
		expect(entry.endpoints.length > 0, entry.sdk,).toBe(true,);
		const cited = rows.some((row,) => row.sdk.includes(entry.sdk,),);
		expect(cited, `${entry.sdk} is cited by a row`,).toBe(true,);
		for (const via of entry.viaCli) {
			for (const command of via.cli) {
				const [, resource, action,] = command.split(" ",);
				expect(registry[resource]?.[action], command,).toBeDefined();
			}
		}
	}
});

/**
 * Rows the matrix once mis-stated (wrong verb, path, or SDK method) are replayed
 * against a local server: the request each SDK method really sends must equal
 * what its matrix row claims (the documented route, or the recorded deviation).
 */
const wireCases: {
	method: string;
	uri: string;
	sdk: string;
	call: (c: DataikuClient,) => Promise<unknown>;
}[] = [
	{
		method: "GET",
		uri: "/projects/{projectKey}/datasets/{datasetName}/data-quality/status",
		sdk: "DataQualityResource.currentStatus",
		call: (c,) => c.dataQuality.currentStatus("DS", "TEST",),
	},
	{
		method: "GET",
		uri:
			"/projects/{projectKey}/datasets/{datasetName}/data-quality/status-by-partition{?includeAllPartitions}",
		sdk: "DataQualityResource.status",
		call: (c,) => c.dataQuality.status("DS", "TEST",),
	},
	{
		method: "POST",
		uri: "/projects/{projectKey}/savedmodels/",
		sdk: "SavedModelsResource.createExternal",
		call: (c,) =>
			c.savedModels.createExternal({ name: "M", savedModelType: "MLFLOW_PYFUNC", }, "TEST",),
	},
	{
		method: "POST",
		uri: "/projects/{projectKey}/savedmodels/{savedModelId}/actions/delete-versions",
		sdk: "SavedModelsResource.deleteVersions",
		call: (c,) => c.savedModels.deleteVersions(["V1",], undefined, "SM1", "TEST",),
	},
	{
		method: "GET",
		uri: "/plugins/{pluginId}/gitBranches",
		sdk: "PluginsResource.listGitBranches",
		call: (c,) => c.plugins.listGitBranches("plug",),
	},
	{
		method: "POST",
		uri: "/projects/{projectKey}/dashboards/{dashboardId}/actions/export",
		sdk: "DashboardsResource.export",
		call: (c,) => c.dashboards.export("D1", { projectKey: "TEST", },),
	},
	{
		method: "GET",
		uri: "/admin/external-users",
		sdk: "UsersResource.externalUsers",
		call: (c,) => c.users.externalUsers(),
	},
	{
		method: "GET",
		uri: "/admin/external-groups",
		sdk: "UsersResource.externalGroups",
		call: (c,) => c.users.externalGroups(),
	},
	{
		method: "GET",
		uri: "/projects/{projectKey}/datasets/{datasetName}/metrics/last/{partition}",
		sdk: "MetricsResource.getDatasetMetrics",
		call: (c,) => c.metrics.getDatasetMetrics("DS", "TEST", { partition: "2024", },),
	},
	{
		method: "GET",
		uri: "/projects/{projectKey}/models/lab/{analysisId}/{mlTaskId}/models-snippets",
		sdk: "MlTasksResource.modelsSnippets",
		call: (c,) => c.mlTasks.modelsSnippets("AN", "TASK", { projectKey: "TEST", },),
	},
	{
		method: "GET",
		uri: "/publicapi/feature-store/feature-groups",
		sdk: "FeatureStoreResource.listFeatureGroups",
		call: (c,) => c.featureStore.listFeatureGroups(),
	},
];

const SEGMENT = "[^/]+";
function requestMatcher(request: string,): { method: string; path: RegExp; } {
	const [method, rawPath,] = request.split(" ",);
	const path = (rawPath ?? "").replace(/\{\?[^}]*\}/g, "",).replace(/\/$/, "",).replace(
		/^\/public\/api/,
		"",
	);
	const source = path.split("/",).map((part,) =>
		/^\{[^}]*\}$/.test(part,) ? SEGMENT : part.replace(/[.*+?^${}()|[\]\\]/g, "\\$&",),
	).join("/",);
	return { method, path: new RegExp(`^/public/api${source}/?$`,), };
}

it("sends exactly the request a corrected matrix row claims", async () => {
	const seen: { method: string; path: string; }[] = [];
	const server = createServer((req, res,) => {
		seen.push({ method: req.method ?? "", path: (req.url ?? "").split("?",)[0], },);
		req.resume();
		res.setHeader("Content-Type", "application/json",);
		res.end("{}",);
	},);
	const listening = Promise.withResolvers<void>();
	server.listen(0, "127.0.0.1", () => listening.resolve(),);
	await listening.promise;
	const { port, } = server.address() as AddressInfo;
	const client = new DataikuClient({
		url: `http://127.0.0.1:${String(port,)}`,
		apiKey: "test-key",
		projectKey: "TEST",
		retryMaxAttempts: 1,
	},);
	try {
		for (const wire of wireCases) {
			const row = rows.find((candidate,) =>
				candidate.method === wire.method && candidate.uri === wire.uri,
			);
			expect(row, `${wire.method} ${wire.uri} is in the matrix`,).toBeDefined();
			expect(row?.status,).toBe("implemented",);
			expect(row?.sdk,).toContain(wire.sdk,);
			const claimed = row?.deviation?.sdkRequest.split(" (default)",)[0]
				?? `${wire.method} ${wire.uri}`;
			const expected = requestMatcher(claimed,);
			seen.length = 0;
			await wire.call(client,).catch(() => undefined,);
			const first = seen[0];
			expect(first?.method, wire.sdk,).toBe(expected.method,);
			expect(first?.path, wire.sdk,).toMatch(expected.path,);
		}
	} finally {
		const closed = Promise.withResolvers<void>();
		server.close(() => closed.resolve(),);
		server.closeAllConnections();
		await closed.promise;
	}
});
