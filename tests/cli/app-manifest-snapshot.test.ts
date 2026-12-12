import { describe, expect, it, } from "bun:test";
import { mkdtempSync, rmdirSync, } from "node:fs";
import { stableHash, } from "../../src/utils/stable-hash.js";
import {
	dss,
	dssFailure,
	join,
	readBody,
	readFileSync,
	rmSync,
	sendJson,
	tmpdir,
	withCliServer,
	writeFileSync,
} from "./_harness.js";

function writeMockCredentials(dir: string, url: string,) {
	writeFileSync(
		join(dir, "credentials.json",),
		JSON.stringify({ url, apiKey: "test-key", projectKey: "TEST", },),
	);
	return { cwd: dir, env: { DATAIKU_DISABLE_ENV: "1", DSS_CONFIG_DIR: dir, }, };
}

describe("app manifest-snapshot", () => {
	it("writes one paired snapshot to disk and verifies an edit without extra manifest reads", async () => {
		const dir = mkdtempSync(join(tmpdir(), "dss-manifest-snapshot-",),);
		const snapshotFile = join(dir, "snapshot.json",);
		const editFile = join(dir, "edit.json",);
		const basePath = "/public/api/projects/TEMPLATE";
		const manifestPath = `${basePath}/app-manifest`;
		const requests: string[] = [];
		const baseline = {
			id: "app-id-not-project-key",
			projectAppType: "APP_TEMPLATE",
			version: "1.2",
			versionNotes: "draft",
			custom: { unknown: null, enabled: true, },
			homepageSections: [{ tiles: [{ type: "CUSTOM", config: { scenarioId: "opaque", }, },], },],
		};
		const form = {
			type: "PROJECT_VARIABLES_EDIT",
			behavior: "MODAL",
			params: [{ name: "name", label: "Name", type: "STRING", },],
		};
		const scenario = { type: "SCENARIO_RUN", scenarioId: "RUN", buttonText: "Run", };
		const download = {
			type: "DOWNLOAD_MANAGED_FOLDER_FILE",
			folderId: "results-id",
			itemPath: "result.json",
		};
		const expected = {
			...baseline,
			homepageSections: [...baseline.homepageSections, { tiles: [form, scenario, download,], },],
		};
		const readback = {
			...baseline,
			homepageSections: [
				...baseline.homepageSections,
				{
					tiles: [
						{
							...form,
							envSelection: { envMode: "INHERIT", },
							params: [{ ...form.params[0], allowDuplicates: true, },],
						},
						scenario,
						download,
					],
				},
			],
		};
		const read = `GET ${manifestPath}`;
		const referenceRequests = [
			`GET ${basePath}/scenarios/`,
			`GET ${basePath}/managedfolders/`,
			`GET ${basePath}/variables/`,
		];
		const checks = ["scenario", "folder", "variable",].map(kind => ({
			kind,
			status: "ok",
			checked: 1,
			malformed: 0,
			missing: 0,
		}),);
		let afterPut = false;
		let submitted: unknown;
		try {
			await withCliServer(async (req, res,) => {
				const path = new URL(req.url ?? "/", "http://localhost",).pathname;
				const request = `${req.method} ${path}`;
				requests.push(request,);
				switch (request) {
					case read:
						sendJson(res, afterPut ? readback : baseline,);
						break;
					case referenceRequests[0]:
						sendJson(res, [{ id: "RUN", name: "Run", },],);
						break;
					case referenceRequests[1]:
						sendJson(res, [{ id: "results-id", name: "Results", },],);
						break;
					case referenceRequests[2]:
						sendJson(res, { standard: { name: "Ada", }, local: {}, },);
						break;
					case `PUT ${manifestPath}`:
						submitted = JSON.parse(await readBody(req,),);
						afterPut = true;
						res.statusCode = 204;
						res.end();
						break;
					default:
						sendJson(res, { message: `unexpected ${request}`, }, 404,);
				}
			}, async url => {
				const opts = writeMockCredentials(dir, url,);
				const snapshotNotice = await dss([
					"app",
					"manifest-snapshot",
					"--project-key",
					"TEMPLATE",
					"--output",
					snapshotFile,
				], opts,);
				const snapshotText = readFileSync(snapshotFile, "utf8",);
				expect(JSON.parse(snapshotNotice.stdout,),).toEqual({
					path: snapshotFile,
					bytes: Buffer.byteLength(snapshotText,),
				},);
				const snapshot = JSON.parse(snapshotText,);
				expect(snapshot,).toEqual({
					projectKey: "TEMPLATE",
					projectAppType: "APP_TEMPLATE",
					appId: baseline.id,
					version: baseline.version,
					versionNotes: baseline.versionNotes,
					manifestHash: stableHash(baseline,),
					manifest: baseline,
				},);
				expect(requests,).toEqual([read,],);

				snapshot.manifest.homepageSections.push({ tiles: [form, scenario, download,], },);
				writeFileSync(editFile, JSON.stringify(snapshot.manifest,),);
				const save = [
					"app",
					"save-instance-manifest",
					"--project-key",
					"TEMPLATE",
					"--expect-hash",
					snapshot.manifestHash,
					"--data-file",
					editFile,
				];
				const preview = JSON.parse((await dss([...save, "--dry-run",], opts,)).stdout,);
				expect(preview,).toMatchObject({
					outcome: "dry-run",
					putAttempts: 0,
					verification: { verified: false, appId: baseline.id, checks, },
				},);
				expect(requests,).toEqual([read, read, ...referenceRequests,],);

				const applied = JSON.parse((await dss(save, opts,)).stdout,);
				expect(submitted,).toEqual(expected,);
				expect(applied,).toMatchObject({
					outcome: "persisted",
					persisted: true,
					putAttempts: 1,
					beforeHash: snapshot.manifestHash,
					desiredHash: stableHash(expected,),
					afterHash: stableHash(readback,),
					normalizedFields: expect.arrayContaining([
						'$["homepageSections"][1]["tiles"][0]["envSelection"]',
						'$["homepageSections"][1]["tiles"][0]["params"][0]["allowDuplicates"]',
					],),
				},);
				expect(applied.verification,).toEqual({ appId: baseline.id, verified: true, checks, },);
				expect(applied.manifest,).toBeUndefined();
				expect(requests,).toEqual([
					read,
					read,
					...referenceRequests,
					read,
					...referenceRequests,
					`PUT ${manifestPath}`,
					read,
				],);
			},);
		} finally {
			rmSync(join(dir, "credentials.json",), { force: true, },);
			rmSync(snapshotFile, { force: true, },);
			rmSync(editFile, { force: true, },);
			rmdirSync(dir,);
		}
	});

	it("uses the configured project and existing project-type fallback, and rejects positionals", async () => {
		const manifest = { version: 123, homepageSections: [], };
		const requests: string[] = [];
		const dir = mkdtempSync(join(tmpdir(), "dss-manifest-snapshot-",),);
		try {
			await withCliServer((req, res,) => {
				const request = `${req.method} ${req.url}`;
				requests.push(request,);
				if (request === "GET /public/api/projects/TEST/app-manifest") sendJson(res, manifest,);
				else if (request === "GET /public/api/projects/TEST/") {
					sendJson(res, { projectAppType: "APP_INSTANCE", },);
				} else sendJson(res, { message: `unexpected ${request}`, }, 404,);
			}, async url => {
				const opts = writeMockCredentials(dir, url,);
				const failure = await dssFailure(["app", "manifest-snapshot", "WRONG",], opts,);
				expect(failure.code,).toBe(1,);
				expect(requests,).toEqual([],);
				const result = JSON.parse((await dss(["app", "manifest-snapshot",], opts,)).stdout,);
				expect(result,).toEqual({
					projectKey: "TEST",
					projectAppType: "APP_INSTANCE",
					appId: null,
					version: null,
					versionNotes: null,
					manifestHash: stableHash(manifest,),
					manifest,
				},);
			},);
		} finally {
			rmSync(join(dir, "credentials.json",), { force: true, },);
			rmdirSync(dir,);
		}
		expect(requests,).toEqual([
			"GET /public/api/projects/TEST/app-manifest",
			"GET /public/api/projects/TEST/",
		],);
	});
});
